#include <iostream>
#include <string>
#include <vector>
#include <queue>
#include <mutex>
#include <thread>
#include <chrono>
#include <curl/curl.h>
#include <websocketpp/config/asio_client.hpp>
#include <websocketpp/client.hpp>
#include <nlohmann/json.hpp>
#include <signal.h>

//create bsts 

using json = nlohmann::json;
using namespace std;

// WebSocket client type
typedef websocketpp::client<websocketpp::config::asio_tls_client> client;
typedef websocketpp::lib::shared_ptr<websocketpp::lib::asio::ssl::context> context_ptr;

enum class Side{
    Buy,
    Sell
};

enum class OrderType{
    GoodTillCancel,
    FillAndKill,
};

using Price = double ;
using Volume = double;
using OrderId = std::uint64_t;

// struct LevelInfo{
//     Price price_;
//     Volume volume_;
// };

// struct 

// std::vector<std::pair<Price,Volume>> BuyLevels;
// std::vector<std::pair<Price,Volume>> SellLevels;

// using LevelInfos = std::vector<LevelInfo>;


// class OrderLevelInfos{
//     OrderLevelInfos(const LevelInfos& bids, const LevelInfos& asks): 
//     bids_{ bids },    
//     asks_{ asks }
//     { };
//     const LevelInfos& GetBids() const {return bids_;}
//     const LevelInfos& GetAsks() const {return asks_;}
//     private:
//         LevelInfos bids_;
//         LevelInfos asks_;
// };





// class OrderManager{    
//     public:
//         OrderManager();
//         void add_order(Order order);
//         void cancel_order(int order_id);
//         void modify_order(int order_id, int new_quantity, int new_price);
//         void match_orders();
//         float get_best_bid();
//         float get_best_ask();
//         int get_order_book_depth();
// };

// using Trades = std::vector<Trade>;
// //is this just a vector of orders
// class OrderBook{
//     public:
//         OrderBook(OrderManager order_manager, std::vector<Order> orders);
//         void AddOrder(Side side, Price price, Volume volume) {
//             if (side == Side::Buy) {
//                 return AddOrder(BuyLevels, price, volume, std::less<Price>());
//             }
//             else {
//                 return AddOrder(SellLevels, price, volume, std::greater<Price>());
//             }   
//         }

//         template <class T, class Compare>
//         void AddOrder(T& levels, Price price, Volume volume, Compare comp) {
//             // Find the correct position to insert using lower_bound
//             auto it = std::lower_bound(levels.begin(), levels.end(), price,
//                 [comp](const auto& p, Price price) { return comp(p.first, price); });
            
//             // If order at this price level already exists, add to existing volume
//             if (it != levels.end() && it->first == price) {
//                 it->second += volume;
//             }
//             else {
//                 // Insert new price level at correct position
//                 levels.insert(it, {price, volume});
//             }
//         }

//         void ModifyOrder(Side side, OrderId orderId, Price price, Volume volume){
//             if (side == Side::Buy) {
//                 BuyLevels[orderId].first = price;
//                 BuyLevels[orderId].second = volume;
//             }
//             else {
//                 SellLevels[orderId].first = price;
//                 SellLevels[orderId].second = volume;
//             }   
//         }

//         void CancelOrder(Side side, OrderId orderId){
//             if(side==Side::Buy){
//                 BuyLevels.erase(BuyLevels.begin() + orderId);
//             }
//             else{
//                 SellLevels.erase(SellLevels.begin() + orderId);
//             }
//         }




//         template <class T, class Compare>
//         void AddOrder(T& levels, Price price, Volume volume, Compare comp) {
//             // Find the correct position to insert using lower_bound
//             auto it = std::lower_bound(levels.begin(), levels.end(), price,
//                 [comp](const auto& p, Price price) { return comp(p.first, price); });
            
//             // If order at this price level already exists, add to existing volume
//             if (it != levels.end() && it->first == price) {
//                 it->second += volume;
//             }
//             else {
//                 // Insert new price level at correct position
//                 levels.insert(it, {price, volume});
//             }
//         }


//         void PrintOrderBook(const std::string& symbol) {
//             std::cout << "=== " << symbol << " ===" << std::endl;
//             std::cout << "ASKS:" << std::endl;
//             // Print top 5 asks (lowest prices first)
//             std::cout << "BIDS:" << std::endl;
//             // Print top 5 bids (highest prices first)
//         }


// };

struct PriceLevel{
    Price price_;
    Volume volume_;
};


struct DepthUpdate {
    uint64_t lastUpdateId;
    vector<PriceLevel> bids;
    vector<PriceLevel> asks;
};

class BinanceOrderBook {
private:
    string symbol_;
    uint64_t lastUpdateId_ = 0;
    vector<PriceLevel> bids_;
    vector<PriceLevel> asks_;
    queue<DepthUpdate> update_cache_;
    mutex orderbook_mutex_;
    bool initialized_ = false;
    
    client ws_client_;
    websocketpp::connection_hdl connection_;
    thread ws_thread_;


public: 
    BinanceOrderBook(const string& symbol) : symbol_(symbol) {
        // Initialize WebSocket client
        ws_client_.clear_access_channels(websocketpp::log::alevel::all);
        ws_client_.clear_error_channels(websocketpp::log::elevel::all);
        ws_client_.init_asio();
        ws_client_.set_tls_init_handler(bind(&BinanceOrderBook::on_tls_init, this, placeholders::_1));
        ws_client_.set_message_handler(bind(&BinanceOrderBook::on_message, this, placeholders::_1, placeholders::_2));
        ws_client_.set_open_handler(bind(&BinanceOrderBook::on_open, this, placeholders::_1));
        ws_client_.set_fail_handler(bind(&BinanceOrderBook::on_fail,this,  placeholders::_1));
        ws_client_.set_close_handler(bind(&BinanceOrderBook::on_close,this,  placeholders::_1));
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
    }
    void on_fail(websocketpp::connection_hdl hdl) {
        std::cout << "WebSocket connection failed!" << std::endl;
    }

    void on_message(websocketpp::connection_hdl hdl, client::message_ptr msg) {
        json message = json::parse(msg->get_payload());
        DepthUpdate depthUpdate;
        depthUpdate.lastUpdateId = message["u"]; 
        if (message.contains("b") && message["b"].is_array()) {
            for (const auto& bid : message["b"]) {
                Price price = stod(bid[0].get<string>());
                Volume quantity = stod(bid[1].get<string>());
                depthUpdate.bids.push_back({price, quantity});
            }
        }

        if (message.contains("a") && message["a"].is_array()) {
            for (const auto& ask : message["a"]) {
                Price price = stod(ask[0].get<string>());
                Volume quantity = stod(ask[1].get<string>());
                depthUpdate.asks.push_back({price, quantity});
            }
        }
        applyDepthUpdate(depthUpdate);
    }

    void applyDepthUpdate(DepthUpdate depthUpdate){
        lock_guard<mutex> lock(orderbook_mutex_);
        if (!initialized_) {
            // Buffer updates until we get initial snapshot
            update_cache_.push(depthUpdate);
            return;
        }
        if (depthUpdate.lastUpdateId <= lastUpdateId_){
            return;
        }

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
            
            // Only process updates that come after our snapshot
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
        curl_easy_setopt(curl, CURLOPT_SSL_VERIFYPEER, 0L);
        curl_easy_setopt(curl, CURLOPT_SSL_VERIFYHOST, 0L);

        res = curl_easy_perform(curl);  
        curl_easy_cleanup(curl);
        
        if (res != CURLE_OK) {
            cerr << "Failed to get initial snapshot: " << curl_easy_strerror(res) << endl;
            return false;
        }

        try {
            json snapshot = json::parse(response);
            lock_guard<mutex> lock(orderbook_mutex_);
            lastUpdateId_ = snapshot["lastUpdateId"];


            bids_.clear();
            asks_.clear();
            
            
            if (snapshot.contains("b") && snapshot["b"].is_array()) {
                for (const auto& bid : snapshot["b"]) {
                    PriceLevel p1;
                    p1.price_ = stod(bid[0].get<string>());
                    p1.volume_  = stod(bid[1].get<string>());
                    if(p1.volume_>0){
                        updatePriceLevel(Side::Buy, p1);
                    }
                }
            }
            if(snapshot.contains("a") &&  snapshot["a"].is_array()){
                for (const auto& ask :  snapshot["a"]) {
                    PriceLevel p1;
                    p1.price_ = stod(ask[0].get<string>());
                    p1.volume_  = stod(ask[1].get<string>());
                    if(p1.volume_>0){
                        updatePriceLevel(Side::Sell, p1);
                    }
                }
            }
            initialized_ = true;
            processBufferedUpdates();
            return true;
        } catch (const json::parse_error& e) {
            // Handle the case where the message is not valid JSON
            std::cerr << "Message is not valid JSON. Parse error: " << e.what() << std::endl;
            return false;
        }
        return true;
    }


    bool startWebSocket() {
        try {
            string uri = "wss://stream.binance.com:9443/ws/" + 
                        string(1, tolower(symbol_[0])) + symbol_.substr(1) + "@depth";
            
            // Convert symbol to lowercase for WebSocket
            transform(uri.begin(), uri.end(), uri.begin(), ::tolower);
            
            websocketpp::lib::error_code ec;
            client::connection_ptr con = ws_client_.get_connection(uri, ec);
            
            if (ec) {
                cout << "Could not create connection: " << ec.message() << endl;
                return false;
            }
            
            ws_client_.connect(con);
            
            // Start the WebSocket thread
            ws_thread_ = thread([this]() {
                ws_client_.run();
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
            // Insert new price level at correct position
            if(volume>0 && price>0){
                levels.insert(it, {price, volume});
            }
        }
    }



    void PrintOrderBook(const std::string& symbol) {
        std::cout << "=== " << symbol << " ===" << std::endl;
        std::cout << "ASKS:" << std::endl;
        for(int i=0; i<5; i++){
            std::cout <<i+1<<" "<< "price:"<<asks_[i].price_ <<" "<<"volume:"<<asks_[i].volume_<< std::endl;
        }
        // Print top 5 asks (lowest prices first)
        std::cout << "BIDS:" << std::endl;
        for(int i=0; i<5; i++){
            std::cout <<i+1<<" "<< "price:"<<bids_[i].price_ <<" "<<"volume:"<<bids_[i].volume_<< std::endl;
        }
        // Print top 5 bids (highest prices first)
    }

};

int main(){
    string symbol;
    cout << "Enter Binance symbol (e.g., BTCUSDT): ";
    cin >> symbol;
    
    // Convert to uppercase
    transform(symbol.begin(), symbol.end(), symbol.begin(), ::toupper);
    
    BinanceOrderBook orderbook(symbol);
    
    cout << "Getting initial snapshot..." << endl;
    if (!orderbook.RestApiSnapShot(symbol)) {
        cerr << "Failed to get initial snapshot" << endl;
        return 1;
    }
    
    cout << "Starting WebSocket connection..." << endl;
    if (!orderbook.startWebSocket()) {
        cerr << "Failed to start WebSocket" << endl;
        return 1;
    }
    
    cout << "Press Ctrl+C to stop..." << endl;
    
    // Keep running until interrupted
    while (true) {
        this_thread::sleep_for(chrono::seconds(1));
    }
    
    return 0;


    // volatile bool running = true;
    // void signalHandler(int signum) { running = false; }


    return 0;
}


