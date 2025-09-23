#include <iostream>
#include <string>
#include <vector>
#include <queue>
#include <mutex>
#include <atomic>
#include <thread>
#include <curl/curl.h>
#include <websocketpp/config/asio_client.hpp>
#include <websocketpp/client.hpp>
#include <nlohmann/json.hpp>
#include <signal.h>
#include <chrono>
#include <algorithm>  
#include <functional> 
#include <limits>     
#include <csignal>


using json = nlohmann::json;
using namespace std;
using namespace std::chrono;

// WebSocket client type
typedef websocketpp::client<websocketpp::config::asio_tls_client> client;
typedef websocketpp::lib::shared_ptr<websocketpp::lib::asio::ssl::context> context_ptr;
std::map<websocketpp::connection_hdl, high_resolution_clock::time_point, std::owner_less<websocketpp::connection_hdl>> pings_sent;

std::atomic<bool> should_stop_{false};

enum class Side{
    Buy,
    Sell
};


using Price = std::uint32_t;
using Volume = float;

struct PriceLevel{
    Price price_;
    Volume volume_;
};


struct DepthUpdate {
    uint64_t lastUpdateId;
    vector<PriceLevel> bids;
    vector<PriceLevel> asks;
};

struct EndpointResult {
    std::string url;
    float latency_ms;
    bool success;
    
    EndpointResult(const std::string& u, float l, bool s) 
        : url(u), latency_ms(l), success(s) {}
};

class WebSocketLatencyTester {
private:
    client client_;
    std::promise<float> latency_promise_;
    high_resolution_clock::time_point start_time_;
    
public:
    WebSocketLatencyTester() {
        // Configure WebSocket client
        client_.clear_access_channels(websocketpp::log::alevel::all);
        client_.clear_error_channels(websocketpp::log::elevel::all);
        client_.init_asio();
        client_.set_tls_init_handler([this](websocketpp::connection_hdl hdl) {
            return on_tls_init(hdl);
        });
        client_.set_open_handler([this](websocketpp::connection_hdl hdl) {
            on_open(hdl);
        });
        client_.set_fail_handler([this](websocketpp::connection_hdl hdl) {
            on_fail(hdl);
        });
        client_.set_close_handler([this](websocketpp::connection_hdl hdl) {
            on_close(hdl);
        });
    }
    
    float testEndpoint(const std::string& endpoint, int timeout_seconds = 5) {
        // Reset promise for new test
        latency_promise_ = std::promise<float>();
        auto future = latency_promise_.get_future();
        
        try {
            websocketpp::lib::error_code ec;
            client::connection_ptr con = client_.get_connection(endpoint, ec);
            
            if (ec) {
                std::cout << "Connection creation failed for " << endpoint << ": " << ec.message() << std::endl;
                return std::numeric_limits<float>::max();
            }
            
            start_time_ = high_resolution_clock::now();
            client_.connect(con);
            
            // Run client in separate thread
            // std::thread client_thread([this]() {
                client_.run();
            // });
            
            // Wait for result with timeout
            auto status = future.wait_for(std::chrono::seconds(timeout_seconds));
            
            if (status == std::future_status::timeout) {
                std::cout << "Timeout testing " << endpoint << std::endl;
                client_.stop();
                // client_thread.join();
                return std::numeric_limits<float>::max();
            }
            
            float latency = future.get();
            client_.stop();
            // client_thread.join();
            
            // Reset client for next test
            client_.reset();
            
            return latency;
            
        } catch (const std::exception& e) {
            std::cout << "Exception testing " << endpoint << ": " << e.what() << std::endl;
            return std::numeric_limits<float>::max();
        }
    }
    
private:
    context_ptr on_tls_init(websocketpp::connection_hdl hdl) {
        context_ptr ctx = websocketpp::lib::make_shared<boost::asio::ssl::context>(boost::asio::ssl::context::sslv23);
        try {
            ctx->set_options(boost::asio::ssl::context::default_workarounds |
                            boost::asio::ssl::context::no_sslv2 |
                            boost::asio::ssl::context::no_sslv3 |
                            boost::asio::ssl::context::single_dh_use);
            ctx->set_verify_mode(boost::asio::ssl::verify_none);
        } catch (std::exception& e) {
            std::cout << "TLS init error: " << e.what() << std::endl;
        }
        return ctx;
    }
    
    void on_open(websocketpp::connection_hdl hdl) {
        auto end_time = high_resolution_clock::now();
        auto duration = duration_cast<microseconds>(end_time - start_time_);
        float latency_ms = duration.count() / 1000.0f;
        
        std::cout << "Connected successfully, latency: " << latency_ms << " ms" << std::endl;
        latency_promise_.set_value(latency_ms);
        
        // Close connection immediately after test
        websocketpp::lib::error_code ec;
        client_.close(hdl, websocketpp::close::status::normal, "Latency test complete", ec);
    }
    
    void on_fail(websocketpp::connection_hdl hdl) {
        std::cout << "Connection failed" << std::endl;
        latency_promise_.set_value(std::numeric_limits<float>::max());
    }
    
    void on_close(websocketpp::connection_hdl hdl) {
        std::cout << "Connection closed" << std::endl;
    }
};

class BinanceEndpointSelector {
private:
    WebSocketLatencyTester tester_;
    
public:
    std::string selectBestEndpoint(const std::string& symbol) {
        std::vector<std::string> endpoints = {
            "wss://stream.binance.com:9443/ws/",
            "wss://stream.binance.com:443/ws/",
            "wss://stream.binance.us:9443/ws/" 
        };
        
        std::vector<EndpointResult> results;
        
        std::cout << "Testing endpoints for latency..." << std::endl;
        
        for (const auto& base_endpoint : endpoints) {
            std::string full_url = createWebSocketUrl(base_endpoint, symbol);
            
            std::cout << "Testing: " << full_url << std::endl;
            float latency = tester_.testEndpoint(full_url);
            bool success = latency != std::numeric_limits<float>::max();
            
            results.emplace_back(base_endpoint, latency, success);
            
            if (success) {
                std::cout << "✓ " << base_endpoint << " - " << latency << " ms" << std::endl;
            } else {
                std::cout << "✗ " << base_endpoint << " - FAILED" << std::endl;
            }
            
        }
        
        auto best = std::min_element(results.begin(), results.end(),
            [](const EndpointResult& a, const EndpointResult& b) {
                if (!a.success) return false;
                if (!b.success) return true;
                return a.latency_ms < b.latency_ms;
            });
            
        if (best != results.end() && best->success) {
            std::cout << "\n Best endpoint: " << best->url 
                      << " (latency: " << best->latency_ms << " ms)" << std::endl;
            return best->url;
        } else {
            std::cout << "\n No working endpoints found! Using default." << std::endl;
            return endpoints[0]; 
            // Fallback to first endpoint
        }
    }
    
private:
    std::string createWebSocketUrl(const std::string& base_url, const std::string& symbol) {
        std::string lower_symbol = symbol;
        std::transform(lower_symbol.begin(), lower_symbol.end(), lower_symbol.begin(), ::tolower);
        
        return base_url + lower_symbol + "@depth";
    }
};

class BinanceOrderBook {
private:
    string symbol_;
    uint64_t lastUpdateId_ = 0;
    vector<PriceLevel> bids_;
    vector<PriceLevel> asks_;
    queue<DepthUpdate> update_cache_;
    // mutex orderbook_mutex_;
    bool initialized_ = false;
    
    client ws_client_;
    websocketpp::connection_hdl connection_;
    thread ws_thread_;
    BinanceEndpointSelector endpoint_selector_;
    std::string best_endpoint_;


public: 
    BinanceOrderBook(const string& symbol) : symbol_(symbol) {
        ws_client_.clear_access_channels(websocketpp::log::alevel::all);
        ws_client_.clear_error_channels(websocketpp::log::elevel::all);
        ws_client_.init_asio();
        ws_client_.set_tls_init_handler(bind(&BinanceOrderBook::on_tls_init, this, placeholders::_1));
        ws_client_.set_message_handler(bind(&BinanceOrderBook::on_message, this, placeholders::_1, placeholders::_2));
        ws_client_.set_open_handler(bind(&BinanceOrderBook::on_open, this, placeholders::_1));
        ws_client_.set_fail_handler(bind(&BinanceOrderBook::on_fail,this,  placeholders::_1));
        ws_client_.set_close_handler(bind(&BinanceOrderBook::on_close,this,  placeholders::_1));
        ws_client_.set_ping_handler(bind(&BinanceOrderBook::handle_ping,this,placeholders::_1,placeholders::_2));
        best_endpoint_ = endpoint_selector_.selectBestEndpoint(symbol);
    }

    context_ptr on_tls_init(websocketpp::connection_hdl hdl) {
        context_ptr ctx = websocketpp::lib::make_shared<boost::asio::ssl::context>(boost::asio::ssl::context::sslv23);

        try {
                ctx->set_options(boost::asio::ssl::context::default_workarounds |
                                boost::asio::ssl::context::no_sslv2 |
                                boost::asio::ssl::context::no_sslv3 |
                                boost::asio::ssl::context::single_dh_use);
                ctx->set_verify_mode(boost::asio::ssl::verify_none);
            } catch (std::exception& e) {
                std::cout << "TLS Initialization Error: " << e.what() << std::endl;
            }
        return ctx;
    }
        
    void on_open(websocketpp::connection_hdl hdl) {
        cout << "Connection opened. Starting ping timer." << endl;
    }

    void on_fail(websocketpp::connection_hdl hdl) {
        cout << "Connection failed" << endl;
    }

    void on_message(websocketpp::connection_hdl hdl, client::message_ptr msg) {
        json message = json::parse(msg->get_payload());
        DepthUpdate depthUpdate;
        depthUpdate.lastUpdateId = message["u"]; 
        if (message.contains("b") && message["b"].is_array()) {
            for (const auto& bid : message["b"]) {
                Price price = stoi(bid[0].get<string>());
                Volume quantity = stof(bid[1].get<string>());
                depthUpdate.bids.push_back({price, quantity});
            }
        }

        if (message.contains("a") && message["a"].is_array()) {
            for (const auto& ask : message["a"]) {
                Price price = stoi(ask[0].get<string>());
                Volume quantity = stof(ask[1].get<string>());
                depthUpdate.asks.push_back({price, quantity});
            }
        }
        applyDepthUpdate(depthUpdate);
    }

    void applyDepthUpdate(DepthUpdate depthUpdate){
        if (!initialized_) {
            // Buffer updates until initial snapshot gotten
            update_cache_.push(depthUpdate);
            return;
        }
        if (depthUpdate.lastUpdateId <= lastUpdateId_){
            return;
        }
        // lock_guard<mutex> lock(orderbook_mutex_);
        for(const auto& bid: depthUpdate.bids){
            updatePriceLevel(Side::Buy, bid);
        }

        for(const auto& ask: depthUpdate.asks){
            updatePriceLevel(Side::Sell, ask);
        }

        lastUpdateId_ = depthUpdate.lastUpdateId;
        PrintOrderBook(symbol_);
    }   

    void processBufferedUpdates(){
         while (!update_cache_.empty()) {
            DepthUpdate update = update_cache_.front();
            update_cache_.pop();
            
            // Only process updates that come after the snapshot
            if (update.lastUpdateId > lastUpdateId_) {
                applyDepthUpdate(update);
            }
        }
    }

    void on_close(websocketpp::connection_hdl hdl) {
        std::cout << "Disconnected from WebSocket server." << std::endl;
    }

    static size_t WriteCallback(char *ptr, size_t size, size_t nmemb, string *response) {
        size_t total_size = size * nmemb;
        response->append((char*)ptr, total_size);
        return total_size;
    }

    bool RestApiSnapShot(std::string& symbol_){
        CURL* curl;
        CURLcode res;
        string response;
        
        curl = curl_easy_init();
        if (!curl) return false;
        
        string url = "https://api.binance.com/api/v3/depth?symbol=" + symbol_ + "&limit=5000";
        
        curl_easy_setopt(curl, CURLOPT_URL, url.c_str());
        curl_easy_setopt(curl, CURLOPT_WRITEFUNCTION, WriteCallback);
        curl_easy_setopt(curl, CURLOPT_WRITEDATA, &response);
        // curl_easy_setopt(curl, CURLOPT_SSL_VERIFYPEER, 0L);
        curl_easy_setopt(curl, CURLOPT_SSL_VERIFYHOST, 0L);

        res = curl_easy_perform(curl);  
        curl_easy_cleanup(curl);
        
        if (res != CURLE_OK) {
            cerr << "Failed to get initial snapshot: " << curl_easy_strerror(res) << endl;
            return false;
        }

        try {
            json snapshot = json::parse(response);
            // lock_guard<mutex> lock(orderbook_mutex_);
            lastUpdateId_ = snapshot["lastUpdateId"];


            bids_.clear();
            asks_.clear();
            
            
            if (snapshot.contains("b") && snapshot["b"].is_array()) {
                for (const auto& bid : snapshot["b"]) {
                    PriceLevel p1;
                    p1.price_ = stoi(bid[0].get<string>());
                    p1.volume_  = stof(bid[1].get<string>());
                    if(p1.volume_>0){
                        updatePriceLevel(Side::Buy, p1);
                    }
                }
            }
            if(snapshot.contains("a") &&  snapshot["a"].is_array()){
                for (const auto& ask :  snapshot["a"]) {
                    PriceLevel p1;
                    p1.price_ = stoi(ask[0].get<string>());
                    p1.volume_  = stof(ask[1].get<string>());
                    if(p1.volume_>0){
                        updatePriceLevel(Side::Sell, p1);
                    }
                }
            }
            processBufferedUpdates();
            initialized_ = true;
            // return true;
        } catch (const json::parse_error& e) {
            // Handle the case where the message is not valid JSON
            std::cerr << "Message is not valid JSON. Parse error: " << e.what() << std::endl;
            return false;
        }
        return true;
    }

    bool handle_ping (websocketpp::connection_hdl hdl, string payload) {
        return true;
    }


    // void on_pong(client* c, websocketpp::connection_hdl hdl, std::string payload) {
    //     auto now = high_resolution_clock::now();
        
    //     // Find the original ping timestamp
    //     auto it = pings_sent.find(hdl);
    //     if (it != pings_sent.end()) {
    //         auto duration = duration_cast<float>(now - it->second);
    //         std::cout << "Latency to server: " << duration.count() << " ms" << std::endl;
    //         if(duration<min_network_latency){
    //             min_network_latency = duration;
    //             best_endpoint = current_endpoint;
    //         }
    //         pings_sent.erase(it);
    //     }
    // }

    //     // Function to send a periodic ping
    // void send_ping(client* c, websocketpp::connection_hdl hdl) {
    //     std::string timestamp_str = std::to_string(high_resolution_clock::now().time_since_epoch().count());
        
    //     websocketpp::lib::error_code ec;
    //     c->ping(hdl, timestamp_str, ec);
    //     if (ec) {
    //         std::cout << "Error sending ping: " << ec.message() << std::endl;
    //     } else {
    //         pings_sent[hdl] = high_resolution_clock::now();
    //     }
    // }

    
    bool startWebSocket() {
        try {
            std::string uri = best_endpoint_;
            if (best_endpoint_.back() != '/') {
                uri += "/";
            }
            std::string lower_symbol = symbol_;
            std::transform(lower_symbol.begin(), lower_symbol.end(), lower_symbol.begin(), ::tolower);
            uri += lower_symbol + "@depth";
            // string uri = endpoint + 
            //             string(1, tolower(symbol_[0])) + symbol_.substr(1) + "@depth";
            
            // Convert symbol to lowercase for WebSocket
            // transform(uri.begin(), uri.end(), uri.begin(), ::tolower);
            
            websocketpp::lib::error_code ec;
            client::connection_ptr con = ws_client_.get_connection(uri, ec);
            
            if (ec) {
                cout << "Could not create connection: " << ec.message() << endl;
                return false;
            }
            
            ws_client_.connect(con);
            
            // Start the WebSocket thread
            ws_thread_ = thread([this]() {
                while (!should_stop_.load()) {
                try {
                    // Run with timeout so we can check the flag periodically
                    ws_client_.run_one();
                } catch (const std::exception& e) {
                        if (!should_stop_.load()) {
                            cerr << "WebSocket error: " << e.what() << endl;
                        }
                        break;
                    }
                }
                
                // Clean shutdown
                ws_client_.stop();
            });
            
            return true;
            
        } catch (const exception& e) {
            cerr << "WebSocket connection failed: " << e.what() << endl;
            return false;
        }
    }

    void updatePriceLevel(Side side, PriceLevel item ) {
        if (side == Side::Buy) {
            return updatePriceLevel(bids_, item.price_, item.volume_,  std::less<Price>());
        }
        else {
            return updatePriceLevel(asks_, item.price_, item.volume_, std::greater<Price>());
        }   
    }

    template <class T, class Compare>
    void updatePriceLevel(T& levels, Price price, Volume volume, Compare comp) {
        // Find the correct position to insert using lower_bound
        auto it = std::lower_bound(levels.begin(), levels.end(), price,
            [comp](const auto& p, Price price) { return comp(p.price_, price); });
        
        // If order at this price level already exists, add to existing volume
        if (it != levels.end() && it->price_ == price) {
            if(volume==0){
                levels.erase(it);
            }
            else{
                it->volume_ = volume;
            }
        }
        else {
            if(volume>0 && price>0){
                levels.insert(it, {price, volume});
            }
        }
    }



    void PrintOrderBook(const std::string& symbol) {
        std::cout << "=== " << symbol << " ===" << std::endl;
        std::cout << "ASKS:" << std::endl;
        for(int i=0; i<std::min(5, (int)asks_.size()); i++){
            std::cout <<i+1<<" "<< "price:"<<asks_[i].price_ <<" "<<"volume:"<<asks_[i].volume_<< std::endl;
        }
        // Print top 5 asks (lowest prices first)
        std::cout << "BIDS:" << std::endl;
        for(int i=0; i<std::min(5, (int)asks_.size()); i++){
            std::cout <<i+1<<" "<< "price:"<<bids_[i].price_ <<" "<<"volume:"<<bids_[i].volume_<< std::endl;
        }
        // Print top 5 bids (highest prices first)
    }

    void stopWebSocket() {
        should_stop_.store(true);
        ws_client_.stop();  
        
        if (ws_thread_.joinable()) {
            ws_thread_.join();
        }
    }



};
BinanceOrderBook* g_instance = nullptr;

void signalHandler(int signal) {
    if (signal == SIGINT) {
        cout << "\nReceived SIGINT, shutting down gracefully..." << endl;
        if (g_instance) {
            g_instance->stopWebSocket();
        }
        exit(0);
    }
}



int main(){
    string symbol;
    cout << "Enter Binance symbol (e.g., BTCUSDT): ";
    cin >> symbol;
    
    // Convert to uppercase
    transform(symbol.begin(), symbol.end(), symbol.begin(), ::toupper);
    
    BinanceOrderBook orderbook(symbol);
    g_instance = &orderbook;
    
    cout << "Getting initial snapshot..." << endl;
    cout << "Starting WebSocket connection..." << endl;
    if (!orderbook.startWebSocket()) {
        cerr << "Failed to start WebSocket" << endl;
        return 1;
    }
    cout<<"Getting snapshot"<< endl;
    if (!orderbook.RestApiSnapShot(symbol)) {
        cerr << "Failed to get initial snapshot" << endl;
        return 1;
    }

    
    cout << "Press Ctrl+C to stop..." << endl;
    // Keep running until interrupted
    signal(SIGINT, signalHandler);
    while (!should_stop_.load()) {
        this_thread::sleep_for(chrono::seconds(1));
    }

    
    return 0;

}








