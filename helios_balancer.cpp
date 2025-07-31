/*
 * Helios Balancer - A C++ Reverse Proxy with Load Balancing and Health Checks
 *
 * This program implements a multi-threaded reverse proxy that distributes
 * TCP traffic across a pool of backend servers. It includes:
 * - Round Robin Load Balancing
 * - Active Health Checks in a dedicated thread
 * - Automatic failover for unhealthy backends
 * - An event-driven I/O model with epoll and a fixed worker thread pool.
 *
 * How to Compile:
 * g++ -o helios_balancer helios_balancer.cpp -std=c++17 -pthread
 *
 * How to Run:
 * ./helios_balancer
 *
 * Dependencies:
 * - A C++17 compliant compiler
 * - POSIX threads (`pthread`)
 * - Linux `epoll`
 *
 * Configuration:
 * Create a file named `backends.conf` in the same directory.
 * Each line should contain a backend server in the format `ip:port`.
 * Example `backends.conf`:
 * 127.0.0.1:8001
 * 127.0.0.1:8002
 * 127.0.0.1:8003
 */

#include <iostream>
#include <vector>
#include <string>
#include <thread>
#include <atomic>
#include <mutex>
#include <shared_mutex>
#include <chrono>
#include <fstream>
#include <sstream>
#include <optional>
#include <memory>
#include <cstring>
#include <queue>
#include <condition_variable>

// POSIX Headers
#include <sys/socket.h>
#include <netinet/in.h>
#include <arpa/inet.h>
#include <unistd.h>
#include <fcntl.h>
#include <sys/epoll.h> // For epoll

// --- Configuration and Data Structures ---

const int LISTENING_PORT = 8080;
const int BUFFER_SIZE = 4096;
const int HEALTH_CHECK_INTERVAL_S = 5;
const int HEALTH_CHECK_TIMEOUT_MS = 1000;
const int MAX_EPOLL_EVENTS = 128;

// Represents a single backend server
struct BackendServer {
    std::string ip;
    int port;
    std::atomic<bool> is_healthy;

    BackendServer(std::string ip_addr, int p) : ip(std::move(ip_addr)), port(p), is_healthy(false) {}
};

// --- Load Balancer Class ---
// Manages the list of backends, performs load balancing, and runs health checks.
class LoadBalancer {
public:
    // Loads backend configurations from a file.
    LoadBalancer(const std::string& config_file) : next_backend_idx(0) {
        std::ifstream file(config_file);
        if (!file.is_open()) {
            throw std::runtime_error("Could not open backend config file: " + config_file);
        }
        std::string line;
        while (std::getline(file, line)) {
            std::stringstream ss(line);
            std::string ip;
            std::string port_str;
            if (std::getline(ss, ip, ':') && std::getline(ss, port_str)) {
                backends.emplace_back(std::make_shared<BackendServer>(ip, std::stoi(port_str)));
            }
        }
        if (backends.empty()) {
            throw std::runtime_error("No backends configured.");
        }
        std::cout << "Loaded " << backends.size() << " backends." << std::endl;
    }

    // Starts the health check background thread.
    void startHealthChecks() {
        health_check_thread = std::thread(&LoadBalancer::healthCheckLoop, this);
    }

    // Stops the health check thread upon destruction.
    ~LoadBalancer() {
        running = false;
        if (health_check_thread.joinable()) {
            health_check_thread.join();
        }
    }

    // Selects the next healthy backend using Round Robin.
    std::shared_ptr<BackendServer> getNextBackend() {
        std::shared_lock<std::shared_mutex> lock(backends_mutex);
        if (backends.empty()) return nullptr;

        // Create a temporary list of healthy backends to choose from
        std::vector<std::shared_ptr<BackendServer>> healthy_backends;
        for(const auto& backend : backends) {
            if (backend->is_healthy.load()) {
                healthy_backends.push_back(backend);
            }
        }

        if (healthy_backends.empty()) return nullptr;

        size_t idx = next_backend_idx.fetch_add(1) % healthy_backends.size();
        return healthy_backends[idx];
    }

private:
    std::vector<std::shared_ptr<BackendServer>> backends;
    std::atomic<size_t> next_backend_idx;
    std::shared_mutex backends_mutex; // Reader-writer lock for the backends vector
    std::thread health_check_thread;
    std::atomic<bool> running{true};

    // The main loop for the health check thread.
    void healthCheckLoop() {
        while (running) {
            {
                std::shared_lock<std::shared_mutex> lock(backends_mutex);
                for (const auto& backend : backends) {
                    bool is_currently_healthy = checkBackendHealth(backend);
                    if (backend->is_healthy.load() != is_currently_healthy) {
                        backend->is_healthy.store(is_currently_healthy);
                        std::cout << "Backend " << backend->ip << ":" << backend->port
                                  << " is now " << (is_currently_healthy ? "HEALTHY" : "UNHEALTHY") << std::endl;
                    }
                }
            }
            std::this_thread::sleep_for(std::chrono::seconds(HEALTH_CHECK_INTERVAL_S));
        }
    }

    // Performs a single health check on a backend.
    bool checkBackendHealth(const std::shared_ptr<BackendServer>& backend) {
        int sock = socket(AF_INET, SOCK_STREAM, 0);
        if (sock < 0) return false;

        struct timeval timeout;
        timeout.tv_sec = HEALTH_CHECK_TIMEOUT_MS / 1000;
        timeout.tv_usec = (HEALTH_CHECK_TIMEOUT_MS % 1000) * 1000;
        setsockopt(sock, SOL_SOCKET, SO_SNDTIMEO, &timeout, sizeof(timeout));
        setsockopt(sock, SOL_SOCKET, SO_RCVTIMEO, &timeout, sizeof(timeout));

        sockaddr_in server_addr{};
        server_addr.sin_family = AF_INET;
        server_addr.sin_port = htons(backend->port);
        inet_pton(AF_INET, backend->ip.c_str(), &server_addr.sin_addr);

        bool success = (connect(sock, (struct sockaddr*)&server_addr, sizeof(server_addr)) == 0);
        close(sock);
        return success;
    }
};

// --- Connection Handling ---

// Shuttles data between two sockets.
void shuttle_data(int source_fd, int dest_fd) {
    char buffer[BUFFER_SIZE];
    ssize_t bytes_read;
    while ((bytes_read = read(source_fd, buffer, BUFFER_SIZE)) > 0) {
        if (write(dest_fd, buffer, bytes_read) != bytes_read) {
            perror("Failed to write to destination socket");
            break;
        }
    }
}

// Handles a single client connection. This logic is now executed by a worker thread.
void handle_connection(int client_socket, LoadBalancer& lb) {
    std::shared_ptr<BackendServer> backend = lb.getNextBackend();

    if (!backend) {
        std::cerr << "No healthy backends available to handle connection." << std::endl;
        const char* response = "HTTP/1.1 503 Service Unavailable\r\n\r\n";
        write(client_socket, response, strlen(response));
        close(client_socket);
        return;
    }

    // std::cout << "Routing connection to " << backend->ip << ":" << backend->port << std::endl;

    int backend_socket = socket(AF_INET, SOCK_STREAM, 0);
    if (backend_socket < 0) {
        perror("Failed to create backend socket");
        close(client_socket);
        return;
    }

    sockaddr_in backend_addr{};
    backend_addr.sin_family = AF_INET;
    backend_addr.sin_port = htons(backend->port);
    inet_pton(AF_INET, backend->ip.c_str(), &backend_addr.sin_addr);

    if (connect(backend_socket, (struct sockaddr*)&backend_addr, sizeof(backend_addr)) < 0) {
        // perror("Failed to connect to backend");
        close(client_socket);
        close(backend_socket);
        backend->is_healthy.store(false);
        return;
    }

    std::thread client_to_backend(shuttle_data, client_socket, backend_socket);
    std::thread backend_to_client(shuttle_data, backend_socket, client_socket);

    client_to_backend.join();
    backend_to_client.join();

    close(client_socket);
    close(backend_socket);
}

// --- Worker Thread Pool and Main Server ---

std::queue<int> client_queue;
std::mutex queue_mutex;
std::condition_variable queue_cond;

void worker_loop(LoadBalancer& lb) {
    while (true) {
        int client_socket;
        {
            std::unique_lock<std::mutex> lock(queue_mutex);
            queue_cond.wait(lock, [] { return !client_queue.empty(); });
            client_socket = client_queue.front();
            client_queue.pop();
        }
        handle_connection(client_socket, lb);
    }
}


int main() {
    try {
        LoadBalancer lb("backends.conf");
        lb.startHealthChecks();

        int server_fd = socket(AF_INET, SOCK_STREAM, 0);
        if (server_fd == -1) {
            perror("Socket creation failed");
            return EXIT_FAILURE;
        }

        int opt = 1;
        if (setsockopt(server_fd, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt))) {
            perror("setsockopt failed");
            close(server_fd);
            return EXIT_FAILURE;
        }

        sockaddr_in address{};
        address.sin_family = AF_INET;
        address.sin_addr.s_addr = INADDR_ANY;
        address.sin_port = htons(LISTENING_PORT);

        if (bind(server_fd, (struct sockaddr*)&address, sizeof(address)) < 0) {
            perror("Bind failed");
            close(server_fd);
            return EXIT_FAILURE;
        }

        if (listen(server_fd, SOMAXCONN) < 0) {
            perror("Listen failed");
            close(server_fd);
            return EXIT_FAILURE;
        }

        // --- Create Worker Thread Pool ---
        unsigned int num_threads = std::thread::hardware_concurrency();
        if (num_threads == 0) num_threads = 4; // Default to 4 if detection fails
        std::vector<std::thread> worker_threads;
        for (unsigned int i = 0; i < num_threads; ++i) {
            worker_threads.emplace_back(worker_loop, std::ref(lb));
        }
        std::cout << "Launched " << num_threads << " worker threads." << std::endl;

        // --- Event Loop with epoll ---
        int epoll_fd = epoll_create1(0);
        if (epoll_fd == -1) {
            perror("epoll_create1 failed");
            close(server_fd);
            return EXIT_FAILURE;
        }

        epoll_event event{};
        event.events = EPOLLIN;
        event.data.fd = server_fd;
        if (epoll_ctl(epoll_fd, EPOLL_CTL_ADD, server_fd, &event) == -1) {
            perror("epoll_ctl failed");
            close(server_fd);
            close(epoll_fd);
            return EXIT_FAILURE;
        }

        std::vector<epoll_event> events(MAX_EPOLL_EVENTS);
        std::cout << "Helios Balancer listening on port " << LISTENING_PORT << "..." << std::endl;

        while (true) {
            int n = epoll_wait(epoll_fd, events.data(), MAX_EPOLL_EVENTS, -1);
            for (int i = 0; i < n; ++i) {
                if (events[i].data.fd == server_fd) {
                    // New connection on the listening socket
                    sockaddr_in client_addr{};
                    socklen_t client_addr_len = sizeof(client_addr);
                    int client_socket = accept(server_fd, (struct sockaddr*)&client_addr, &client_addr_len);
                    if (client_socket < 0) {
                        perror("Accept failed");
                        continue;
                    }
                    
                    // Add to the queue for a worker to handle
                    {
                        std::lock_guard<std::mutex> lock(queue_mutex);
                        client_queue.push(client_socket);
                    }
                    queue_cond.notify_one();
                }
            }
        }

        close(server_fd);
        close(epoll_fd);
        for(auto& t : worker_threads) {
            if (t.joinable()) t.join();
        }

    } catch (const std::exception& e) {
        std::cerr << "Fatal Error: " << e.what() << std::endl;
        return EXIT_FAILURE;
    }

    return EXIT_SUCCESS;
}
