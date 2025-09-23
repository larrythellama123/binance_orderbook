# Binance Order Book Implementation Documentation

## Overview

This C++ application implements a real-time order book tracker for Binance cryptocurrency trading pairs. It maintains a local copy of the order book by combining REST API snapshots with WebSocket depth updates

## Architecture

The implementation consists of four main classes:

### 1. WebSocketLatencyTester
Tests latency to different Binance WebSocket endpoints to determine the optimal connection.

**Key Features:**
- Measures connection establishment time to WebSocket endpoints
- Uses SSL/TLS configuration for secure connections
- Implements timeout handling for unresponsive endpoints
- Returns latency in milliseconds or infinity for failed connections

### 2. BinanceEndpointSelector
Selects the best Binance WebSocket endpoint based on latency testing.

**Endpoints Tested:**
- `wss://stream.binance.com:9443/ws/`
- `wss://stream.binance.com:443/ws/`
- `wss://stream.binance.us:9443/ws/`

**Selection Logic:**
- Tests all available endpoints
- Chooses the endpoint with lowest successful latency
- Falls back to first endpoint if all tests fail

### 3. BinanceOrderBook (Main Class)
Core implementation that maintains the order book state.

**Key Components:**
- **REST API Integration**: Gets initial snapshot via CURL
- **WebSocket Integration**: Receives real-time depth updates
- **Order Book Management**: Maintains sorted bid/ask levels
- **Thread Safety**: Uses mutex for concurrent access protection

### 4. Supporting Data Structures

```cpp
enum class Side { Buy, Sell };
using Price = std::int32_t;
using Volume = float;

struct PriceLevel {
    Price price_;
    Volume volume_;
};

struct DepthUpdate {
    uint64_t lastUpdateId;
    vector<PriceLevel> bids;
    vector<PriceLevel> asks;
};
```

## Implementation Flow

### 1. Initialization
1. User enters trading symbol (e.g., BTCUSDT)
2. Symbol is converted to uppercase
3. Endpoint selector tests available WebSocket endpoints
4. Best endpoint is selected based on latency

### 2. Order Book Synchronization
Following Binance's recommended approach:

1. **Get Initial Snapshot**
   - HTTP GET request to `/api/v3/depth?symbol={SYMBOL}&limit=5000`
   - Populates initial bid/ask levels
   - Records `lastUpdateId` for synchronization

2. **Start WebSocket Stream**
   - Connects to `{endpoint}/{symbol}@depth`
   - Receives real-time depth updates

3. **Update Processing**
   - Buffers updates received before snapshot completion
   - Processes only updates with `lastUpdateId > snapshot.lastUpdateId`
   - Applies updates to maintain current order book state

### 2. Order Book Updatee Price Level

    Vector is used instead of std::map.std::vector stores elements in a contiguous block of memory, allowing the CPU to prefetch and cache nearby data, leading to fewer cache misses and faster access
    void updatePriceLevel(Side side, PriceLevel item ) {
        if (side == Side::Buy) {
            return updatePriceLevel(bids_, item.price_, item.volume_,  std::less<Price>());
        }
        else {
            return updatePriceLevel(asks_, item.price_, item.volume_, std::greater<Price>());
        }   
    }

    In traditional vector orderbooks, highest bids intuitively should be placed at the top of the vector for easy access since . However, this would result in much more shifting of levels in vector memory. Hence if the vector are reversed, hence we minimize the amount of memory allocation when a new pricelevel appears.

### 3. Order Book Maintenance

**Price Level Updates:**
- **Volume = 0**: Remove price level from order book
- **Volume > 0**: Update existing level or insert new level
- **Sorting**: Bids sorted by price (descending), Asks sorted by price (ascending)

**Thread Safety:**
- All order book modifications protected by `orderbook_mutex_`
- Separate WebSocket thread for message handling

## Key Features

### Endpoint Optimization
- Automatic selection of fastest Binance endpoint
- Latency measurement for connection optimization
- Fallback mechanism for endpoint failures

### Robust Data Handling
- JSON parsing with error handling
- Update buffering during initialization
- Proper sequence number validation

### Real-time Display
- Prints top 5 bid/ask levels after each update
- Clear formatting showing price and volume
- Continuous operation until Ctrl+C

## Dependencies

- **websocketpp**: WebSocket client implementation
- **nlohmann/json**: JSON parsing and manipulation
- **curl**: HTTP REST API requests
- **boost/asio**: Asynchronous I/O operations
- **openssl**: SSL/TLS support for secure connections

## Usage

```bash
# Compile (requires appropriate linking of dependencies)
g++ -std=c++17 binance_orderbook.cpp -lcurl -lssl -lcrypto -lpthread

# Run
./binance_orderbook

# Input example
Enter Binance symbol (e.g., BTCUSDT): ETHUSDT
```

**Sample Output:**
```
Testing endpoints for latency...
Testing: wss://stream.binance.com:9443/ws/ethusdt@depth
✓ wss://stream.binance.com:9443/ws/ - 45.2 ms
...
Best endpoint: wss://stream.binance.com:9443/ws/ (latency: 45.2 ms)

Getting initial snapshot...
Starting WebSocket connection...

=== ETHUSDT ===
ASKS:
1 price:2247 volume:5.234
2 price:2248 volume:3.567
...
BIDS:
1 price:2246 volume:8.912
2 price:2245 volume:4.321
...
```

## Error Handling

- **Network Failures**: Graceful handling of connection issues
- **JSON Parse Errors**: Validation of message format
- **SSL/TLS Issues**: Proper certificate handling
- **Timeout Management**: Prevents indefinite blocking

## Limitations and Known Issues

1. **Price Precision**: Uses integer representation for prices (may need decimal handling for some pairs)
2. **Memory Management**: Unbounded growth potential for large order books
3. **Reconnection Logic**: No automatic reconnection on WebSocket disconnection
4. **Error Recovery**: Limited error recovery mechanisms



## Future Enhancements

- **Reconnection Logic**: Automatic WebSocket reconnection
- **Configuration**: Configurable depth levels and update frequency
- **Metrics**: Latency monitoring and performance statistics
- **Decimal Prices**: Support for high-precision price representation
- **Order Book Visualization**: Enhanced display formatting
- **Multiple Symbols**: Simultaneous tracking of multiple trading pairs
