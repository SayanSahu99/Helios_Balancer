/*
 * Helios Balancer - A C++ Reverse Proxy with Load Balancing and Health Checks
 *
 * This program implements a multi-threaded reverse proxy that distributes
 * TCP traffic across a pool of backend servers. It includes:
 * - Configurable Load Balancing (Round Robin, Least Connections, IP Hash)
 * - Active Health Checks in a dedicated thread
 * - Automatic failover for unhealthy backends
 * - An event-driven I/O model with epoll and a fixed worker thread pool.
 * - Graceful shutdown on SIGINT (Ctrl+C) and SIGTERM.
 * - A thread-safe, time-based response cache for GET requests.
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
 * Create a file named `proxy.conf` in the same directory.
 * Example `proxy.conf`:
 * strategy: round_robin # or least_connections, ip_hash
 * backend: 127.0.0.1:8001
 * backend: 127.0.0.1:8002
 * backend: 127.0.0.1:8003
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
#include <csignal> // For signal handling
#include <unordered_map>
#include <functional> // For std::hash

// POSIX Headers
#include <sys/socket.h>
#include <netinet/in.h>
#include <arpa/inet.h>
#include <unistd.h>
#include <fcntl.h>
#include <sys/epoll.h> // For epoll

// --- Global Shutdown Flag ---
std::atomic<bool> g_shutdown_requested{false};

void signal_handler(int signum) {
    std::cout << "\nCaught signal " << signum << ". Initiating graceful shutdown..." << std::endl;
    g_shutdown_requested = true;
}

// --- Configuration and Data Structures ---

const int LISTENING_PORT = 8080;
const int BUFFER_SIZE = 8192;
const int HEALTH_CHECK_INTERVAL_S = 5;
const int HEALTH_CHECK_TIMEOUT_MS = 1000;
const int MAX_EPOLL_EVENTS = 128;
const int CACHE_TTL_S = 60;

enum class LoadBalancingStrategy {
    RoundRobin,
    LeastConnections,
    IPHash
};

struct BackendServer {
    std::string ip;
    int port;
    std::atomic<bool> is_healthy;
    std::atomic<int> active_connections{0};

    BackendServer(std::string ip_addr, int p) : ip(std::move(ip_addr)), port(p), is_healthy(false) {}
};

struct ClientInfo {
    int socket;
    std::string ip_address;
};

// --- Caching Structures ---
struct CacheEntry {
    std::string response;
    std::chrono::steady_clock::time_point timestamp;
};

class ResponseCache {
public:
    std::optional<std::string> get(const std::string& key) {
        std::shared_lock<std::shared_mutex> lock(cache_mutex);
        auto it = cache.find(key);
        if (it != cache.end()) {
            auto age = std::chrono::duration_cast<std::chrono::seconds>(std::chrono::steady_clock::now() - it->second.timestamp);
            if (age.count() < CACHE_TTL_S) {
                return it->second.response;
            }
        }
        return std::nullopt;
    }

    void put(const std::string& key, const std::string& response) {
        std::unique_lock<std::shared_mutex> lock(cache_mutex);
        cache[key] = {response, std::chrono::steady_clock::now()};
    }

private:
    std::unordered_map<std::string, CacheEntry> cache;
    mutable std::shared_mutex cache_mutex;
};


// --- Load Balancer Class ---
class LoadBalancer {
public:
    LoadBalancer(const std::string& config_file) : next_backend_idx(0), strategy_(LoadBalancingStrategy::RoundRobin) {
        std::ifstream file(config_file);
        if (!file.is_open()) {
            throw std::runtime_error("Could not open config file: " + config_file);
        }
        std::string line;
        while (std::getline(file, line)) {
            std::stringstream ss(line);
            std::string key, value;
            if (std::getline(ss, key, ':') && std::getline(ss, value)) {
                // Trim whitespace
                key.erase(0, key.find_first_not_of(" \t"));
                key.erase(key.find_last_not_of(" \t") + 1);
                value.erase(0, value.find_first_not_of(" \t"));
                value.erase(value.find_last_not_of(" \t") + 1);

                if (key == "backend") {
                    std::stringstream backend_ss(value);
                    std::string ip, port_str;
                    if (std::getline(backend_ss, ip, ':') && std::getline(backend_ss, port_str)) {
                        backends.emplace_back(std::make_shared<BackendServer>(ip, std::stoi(port_str)));
                    }
                } else if (key == "strategy") {
                    if (value == "least_connections") strategy_ = LoadBalancingStrategy::LeastConnections;
                    else if (value == "ip_hash") strategy_ = LoadBalancingStrategy::IPHash;
                    else strategy_ = LoadBalancingStrategy::RoundRobin;
                }
            }
        }
        if (backends.empty()) {
            throw std::runtime_error("No backends configured.");
        }
        std::cout << "Loaded " << backends.size() << " backends." << std::endl;
        std::cout << "Using strategy: " << strategyToString() << std::endl;
    }

    void startHealthChecks() {
        health_check_thread = std::thread(&LoadBalancer::healthCheckLoop, this);
    }

    ~LoadBalancer() {
        if (health_check_thread.joinable()) {
            health_check_thread.join();
        }
    }

    std::shared_ptr<BackendServer> selectBackend(const std::string& client_ip) {
        std::shared_lock<std::shared_mutex> lock(backends_mutex);
        std::vector<std::shared_ptr<BackendServer>> healthy_backends;
        for(const auto& backend : backends) {
            if (backend->is_healthy.load()) {
                healthy_backends.push_back(backend);
            }
        }
        if (healthy_backends.empty()) return nullptr;

        switch(strategy_) {
            case LoadBalancingStrategy::LeastConnections: {
                auto it = std::min_element(healthy_backends.begin(), healthy_backends.end(),
                    [](const auto& a, const auto& b) {
                        return a->active_connections.load() < b->active_connections.load();
                    });
                return *it;
            }
            case LoadBalancingStrategy::IPHash: {
                std::hash<std::string> hasher;
                size_t hash = hasher(client_ip);
                return healthy_backends[hash % healthy_backends.size()];
            }
            case LoadBalancingStrategy::RoundRobin:
            default: {
                size_t idx = next_backend_idx.fetch_add(1) % healthy_backends.size();
                return healthy_backends[idx];
            }
        }
    }

    void incrementConnectionCount(const std::shared_ptr<BackendServer>& backend) {
        if (backend) backend->active_connections++;
    }

    void decrementConnectionCount(const std::shared_ptr<BackendServer>& backend) {
        if (backend) backend->active_connections--;
    }


private:
    std::vector<std::shared_ptr<BackendServer>> backends;
    std::atomic<size_t> next_backend_idx;
    std::shared_mutex backends_mutex;
    std::thread health_check_thread;
    LoadBalancingStrategy strategy_;

    std::string strategyToString() {
        switch(strategy_) {
            case LoadBalancingStrategy::RoundRobin: return "Round Robin";
            case LoadBalancingStrategy::LeastConnections: return "Least Connections";
            case LoadBalancingStrategy::IPHash: return "IP Hash";
            default: return "Unknown";
        }
    }

    void healthCheckLoop() {
        while (!g_shutdown_requested) {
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
            for(int i = 0; i < HEALTH_CHECK_INTERVAL_S && !g_shutdown_requested; ++i) {
                std::this_thread::sleep_for(std::chrono::seconds(1));
            }
        }
        std::cout << "Health checker thread shutting down." << std::endl;
    }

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
void handle_connection(ClientInfo client, LoadBalancer& lb, ResponseCache& cache) {
    char buffer[BUFFER_SIZE];
    ssize_t bytes_read = read(client.socket, buffer, BUFFER_SIZE - 1);
    if (bytes_read <= 0) {
        close(client.socket);
        return;
    }
    buffer[bytes_read] = '\0';
    std::string request_str(buffer);

    std::string method, uri;
    std::stringstream request_line_stream(request_str.substr(0, request_str.find("\r\n")));
    request_line_stream >> method >> uri;

    if (method == "GET") {
        std::string cache_key = method + " " + uri;
        auto cached_response = cache.get(cache_key);
        if (cached_response) {
            // std::cout << "Cache HIT for " << cache_key << std::endl;
            write(client.socket, cached_response->c_str(), cached_response->length());
            close(client.socket);
            return;
        }
        // std::cout << "Cache MISS for " << cache_key << std::endl;
    }

    std::shared_ptr<BackendServer> backend = lb.selectBackend(client.ip_address);
    if (!backend) {
        const char* response = "HTTP/1.1 503 Service Unavailable\r\n\r\n";
        write(client.socket, response, strlen(response));
        close(client.socket);
        return;
    }
    
    lb.incrementConnectionCount(backend);

    int backend_socket = socket(AF_INET, SOCK_STREAM, 0);
    if (backend_socket < 0) {
        perror("Failed to create backend socket");
        close(client.socket);
        lb.decrementConnectionCount(backend);
        return;
    }

    sockaddr_in backend_addr{};
    backend_addr.sin_family = AF_INET;
    backend_addr.sin_port = htons(backend->port);
    inet_pton(AF_INET, backend->ip.c_str(), &backend_addr.sin_addr);

    if (connect(backend_socket, (struct sockaddr*)&backend_addr, sizeof(backend_addr)) < 0) {
        backend->is_healthy.store(false);
        close(client.socket);
        close(backend_socket);
        lb.decrementConnectionCount(backend);
        return;
    }

    if (write(backend_socket, request_str.c_str(), request_str.length()) < 0) {
        perror("Failed to write to backend socket");
    } else {
        std::string full_response;
        char backend_buffer[BUFFER_SIZE];
        while ((bytes_read = read(backend_socket, backend_buffer, BUFFER_SIZE)) > 0) {
            full_response.append(backend_buffer, bytes_read);
        }

        if (write(client.socket, full_response.c_str(), full_response.length()) < 0) {
            perror("Failed to write to client socket");
        }

        if (method == "GET" && !full_response.empty()) {
            std::string cache_key = method + " " + uri;
            cache.put(cache_key, full_response);
        }
    }

    close(client.socket);
    close(backend_socket);
    lb.decrementConnectionCount(backend);
}

// --- Worker Thread Pool and Main Server ---

std::queue<ClientInfo> client_queue;
std::mutex queue_mutex;
std::condition_variable queue_cond;
ResponseCache response_cache; // Global cache instance

void worker_loop(LoadBalancer& lb) {
    while (!g_shutdown_requested) {
        ClientInfo client;
        {
            std::unique_lock<std::mutex> lock(queue_mutex);
            queue_cond.wait(lock, [] { return !client_queue.empty() || g_shutdown_requested; });
            if (g_shutdown_requested && client_queue.empty()) break;
            if (client_queue.empty()) continue;
            client = client_queue.front();
            client_queue.pop();
        }
        handle_connection(client, lb, response_cache);
    }
    std::cout << "Worker thread shutting down." << std::endl;
}


int main() {
    signal(SIGINT, signal_handler);
    signal(SIGTERM, signal_handler);

    try {
        LoadBalancer lb("proxy.conf");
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

        unsigned int num_threads = std::thread::hardware_concurrency();
        if (num_threads == 0) num_threads = 4;
        std::vector<std::thread> worker_threads;
        for (unsigned int i = 0; i < num_threads; ++i) {
            worker_threads.emplace_back(worker_loop, std::ref(lb));
        }
        std::cout << "Launched " << num_threads << " worker threads." << std::endl;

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

        while (!g_shutdown_requested) {
            int n = epoll_wait(epoll_fd, events.data(), MAX_EPOLL_EVENTS, 1000);
            if (n < 0) {
                if (errno == EINTR) continue;
                perror("epoll_wait failed");
                break;
            }

            for (int i = 0; i < n; ++i) {
                if (events[i].data.fd == server_fd) {
                    sockaddr_in client_addr{};
                    socklen_t client_addr_len = sizeof(client_addr);
                    int client_socket = accept(server_fd, (struct sockaddr*)&client_addr, &client_addr_len);
                    if (client_socket < 0) {
                        if (errno != EINTR) perror("Accept failed");
                        continue;
                    }
                    
                    char client_ip_str[INET_ADDRSTRLEN];
                    inet_ntop(AF_INET, &client_addr.sin_addr, client_ip_str, INET_ADDRSTRLEN);

                    {
                        std::lock_guard<std::mutex> lock(queue_mutex);
                        client_queue.push({client_socket, std::string(client_ip_str)});
                    }
                    queue_cond.notify_one();
                }
            }
        }

        std::cout << "Main loop exiting. Cleaning up..." << std::endl;
        queue_cond.notify_all();
        
        for(auto& t : worker_threads) {
            if (t.joinable()) t.join();
        }
        std::cout << "All worker threads joined." << std::endl;

        close(server_fd);
        close(epoll_fd);

    } catch (const std::exception& e) {
        std::cerr << "Fatal Error: " << e.what() << std::endl;
        return EXIT_FAILURE;
    }

    std::cout << "Helios Balancer shut down gracefully." << std::endl;
    return EXIT_SUCCESS;
}
