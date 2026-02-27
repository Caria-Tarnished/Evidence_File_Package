#include <algorithm>
#include <chrono>
#include <ctime>
#include <iostream>
#include <limits>
#include <regex>
#include <string>
#include <thread>
#include <unordered_map>
#include <vector>

#if defined(QS_USE_NLOHMANN_JSON)
#include <nlohmann/json.hpp>
#endif

static long long unix_ts() {
  using namespace std::chrono;
  return duration_cast<seconds>(system_clock::now().time_since_epoch()).count();
}

static std::string to_json_bool(bool v) { return v ? "true" : "false"; }

static std::vector<double> extract_numbers(const std::string &s,
                                           const std::regex &re) {
  std::vector<double> out;
  auto begin = std::sregex_iterator(s.begin(), s.end(), re);
  auto end = std::sregex_iterator();
  for (auto it = begin; it != end; ++it) {
    try {
      out.push_back(std::stod((*it)[1].str()));
    } catch (...) {
    }
  }
  return out;
}

static void write_line(const std::string &json) {
  std::cout << json << "\n";
  std::cout.flush();
}

static std::unordered_map<std::string, long long>
    last_signal_bar_time_by_symbol;

static long long next_generated_request_id() {
  static long long counter = 0;
  counter += 1;
  return counter;
}

static std::string json_escape(const std::string &s) {
  std::string out;
  out.reserve(s.size() + 8);
  for (char c : s) {
    if (c == '"') {
      out += "\\\"";
    } else if (c == '\\') {
      out += "\\\\";
    } else if (c == '\n') {
      out += "\\n";
    } else if (c == '\r') {
      out += "\\r";
    } else if (c == '\t') {
      out += "\\t";
    } else {
      out += c;
    }
  }
  return out;
}

static void write_error(const std::string &code, const std::string &request_id,
                        const std::string &protocol_version) {
  write_line("{\"ok\":false,\"type\":\"error\",\"error\":\"" +
             json_escape(code) + "\",\"ts\":" + std::to_string(unix_ts()) +
             ",\"protocol_version\":" + protocol_version +
             ",\"request_id\":\"" + json_escape(request_id) + "\"}");
}

int main() {
  std::string line;

// ==============================================================================
// 模式 1：完整 JSON 解析模式 (要求编译时引入 nlohmann json 库)
// 在高频交易中，Python 通过系统的标准输入 (stdin) 不断将最新的 K
// 线或行情推过来， C++ 进程通过死循环 `std::getline(std::cin, line)` 按行读取
// JSON 报文。
// ==============================================================================
#if defined(QS_USE_NLOHMANN_JSON)
  while (std::getline(std::cin, line)) {
    if (line.empty()) {
      continue;
    }

    nlohmann::json req = nlohmann::json::parse(line, nullptr, false);
    if (req.is_discarded() || !req.is_object()) {
      write_error("invalid_json", "", "1");
      continue;
    }

    std::string request_id = req.value("request_id", std::string(""));
    const long long proto = req.value("protocol_version", 1);
    const std::string protocol_version = std::to_string(proto);
    const std::string type = req.value("type", std::string(""));

    if (request_id.empty()) {
      request_id = "gen-" + std::to_string(unix_ts()) + "-" +
                   std::to_string(next_generated_request_id());
    }
    if (proto <= 0) {
      write_error("invalid_protocol_version", request_id, protocol_version);
      continue;
    }
    if (type.empty()) {
      write_error("missing_type", request_id, protocol_version);
      continue;
    }

    if (type == "hello") {
      write_line("{\"ok\":true,\"type\":\"hello\",\"ts\":" +
                 std::to_string(unix_ts()) +
                 ",\"protocol_version\":" + protocol_version +
                 ",\"request_id\":\"" + json_escape(request_id) + "\"" +
                 ",\"capabilities\":{" + "\"engine\":\"cpp_demo\"," +
                 "\"supported_types\":[\"hello\",\"ping\",\"sleep\",\"crash\","
                 "\"echo\",\"compute_signals\"]," +
                 "\"features\":{\"strict_request_id\":true,\"json_parser\":"
                 "\"nlohmann\"}" +
                 "}}");
      continue;
    }

    if (type == "ping") {
      write_line(
          "{\"ok\":true,\"type\":\"pong\",\"ts\":" + std::to_string(unix_ts()) +
          ",\"protocol_version\":" + protocol_version + ",\"request_id\":\"" +
          json_escape(request_id) + "\"}");
      continue;
    }

    if (type == "sleep") {
      double seconds = 0.0;
      try {
        seconds = req.value("seconds", 0.0);
      } catch (...) {
        seconds = 0.0;
      }
      if (seconds > 0) {
        std::this_thread::sleep_for(std::chrono::milliseconds(
            static_cast<long long>(seconds * 1000.0)));
      }
      write_line("{\"ok\":true,\"type\":\"slept\",\"seconds\":" +
                 std::to_string(seconds) +
                 ",\"protocol_version\":" + protocol_version +
                 ",\"request_id\":\"" + json_escape(request_id) + "\"}");
      continue;
    }

    if (type == "crash") {
      return 1;
    }

    if (type == "echo") {
      write_line("{\"ok\":true,\"type\":\"echo\""
                 ",\"protocol_version\":" +
                 protocol_version + ",\"request_id\":\"" +
                 json_escape(request_id) + "\"}");
      continue;
    }

    // 【计算交易信号的核心指令】
    // 当 Python 收齐并拼装好最新的 K 线后，会向 C++ 发送 "type":
    // "compute_signals" 指令
    if (type == "compute_signals") {
      nlohmann::json cfg = nlohmann::json::object();
      if (req.contains("config") && req["config"].is_object()) {
        cfg = req["config"];
      }

      // 策略参数提取（比如：涨跌幅阈值、最小 K 线数量、冷却期等）
      const double threshold = cfg.value("threshold", 0.0);
      const int min_bars = cfg.value("min_bars", 2);
      const int cooldown_bars = cfg.value("cooldown_bars", 0);
      const bool invert = cfg.value("invert", false);
      const bool has_position = req.value("has_position", false);
      const std::string symbol =
          req.value("symbol", std::string("__default__"));

      bool buy = false;
      bool sell = false;
      double change = 0.0;
      bool has_change = false;
      std::string reason = "no_signal";

      // C++ 层的 K 线数组
      std::vector<long long> times;
      std::vector<double> closes;

      // 解析从 Python 传过来的 JSON K 线数据，装载入 C++ 的高效率 std::vector
      if (req.contains("candles") && req["candles"].is_array()) {
        for (const auto &c : req["candles"]) {
          if (!c.is_object()) {
            continue;
          }
          try {
            if (c.contains("time")) {
              times.push_back(c.at("time").get<long long>());
            }
          } catch (...) {
          }
          try {
            if (c.contains("close") && !c.at("close").is_null()) {
              closes.push_back(c.at("close").get<double>());
            } else if (c.contains("open") && !c.at("open").is_null()) {
              closes.push_back(c.at("open").get<double>());
            }
          } catch (...) {
          }
        }
      }

      // 【交易冷却检查】
      // 防止高频机器人在同一个信号上疯狂重复下单
      bool in_cooldown = false;
      long long cooldown_left = 0;
      if (cooldown_bars > 0 && !times.empty()) {
        auto it = last_signal_bar_time_by_symbol.find(symbol);
        if (it != last_signal_bar_time_by_symbol.end()) {
          const long long prev = it->second;
          for (size_t i = 0; i < times.size(); i++) {
            if (times[i] == prev) {
              const long long bars_since =
                  static_cast<long long>((times.size() - 1) - i);
              if (bars_since <= static_cast<long long>(cooldown_bars)) {
                in_cooldown = true;
                cooldown_left =
                    static_cast<long long>(cooldown_bars) - bars_since;
                reason = "cooldown";
              }
              break;
            }
          }
        }
      }

      // 【超简单的动量/突破因子计算】
      // 如果倒数第二根K线相比倒数第三根的涨幅，超过设定的阈值
      // (threshold)，则发出作多/做空买卖信号。
      if (!in_cooldown &&
          closes.size() >= static_cast<size_t>(std::max(2, min_bars))) {
        const double p1 = closes[closes.size() - 2];
        const double p2 = closes[closes.size() - 1];
        if (p1 != 0.0) {
          change = (p2 - p1) / p1;
        }
        has_change = true;
        if (change > threshold) {
          buy = true;
          reason = "buy_threshold";
        } else if (change < (-threshold)) {
          sell = true;
          reason = "sell_threshold";
        } else {
          reason = "threshold_not_met";
        }
      } else if (!in_cooldown) {
        reason = "insufficient_bars";
      }

      // 反转策略 (如果配置了倒做)
      if (invert && (buy || sell)) {
        const bool tmp = buy;
        buy = sell;
        sell = tmp;
        reason = "inverted_" + reason;
      }

      // 当前状态与信号合法性校验
      const bool actionable = (buy && !has_position) || (sell && has_position);
      if ((buy || sell) && !actionable) {
        buy = false;
        sell = false;
        reason = "not_actionable";
      }
      if ((buy || sell) && !times.empty()) {
        last_signal_bar_time_by_symbol[symbol] = times.back();
      }

      // 【将 C++ 计算结果发回 Python】
      // 向 stdout（标准输出）写一行基于 JSON 序列化的回复信号，
      // 此时 Python 层的 `proc.request` 收到后就会在交易所下单。
      write_line(
          "{\"ok\":true,\"type\":\"compute_signals\",\"buy\":" +
          to_json_bool(buy) + ",\"sell\":" + to_json_bool(sell) +
          ",\"reason\":\"" + json_escape(reason) + "\"" +
          ",\"change\":" + (has_change ? std::to_string(change) : "null") +
          ",\"threshold\":" + std::to_string(threshold) + ",\"in_cooldown\":" +
          to_json_bool(in_cooldown) + ",\"cooldown_left\":" +
          (in_cooldown ? std::to_string(cooldown_left) : "null") +
          ",\"ts\":" + std::to_string(unix_ts()) +
          ",\"protocol_version\":" + protocol_version + ",\"request_id\":\"" +
          json_escape(request_id) + "\"}");
      continue;
    }

    write_error("unknown_type", request_id, protocol_version);
  }
  return 0;
#else

  const std::regex type_re("\\\"type\\\"\\s*:\\s*\\\"([^\\\"]+)\\\"");
  const std::regex request_id_re(
      "\\\"request_id\\\"\\s*:\\s*\\\"([^\\\"]*)\\\"");
  const std::regex proto_re("\\\"protocol_version\\\"\\s*:\\s*([0-9]+)");
  const std::regex symbol_re("\\\"symbol\\\"\\s*:\\s*\\\"([^\\\"]*)\\\"");
  const std::regex threshold_re("\\\"threshold\\\"\\s*:\\s*([-+0-9.eE]+)");
  const std::regex min_bars_re("\\\"min_bars\\\"\\s*:\\s*([0-9]+)");
  const std::regex cooldown_bars_re("\\\"cooldown_bars\\\"\\s*:\\s*([0-9]+)");
  const std::regex invert_re("\\\"invert\\\"\\s*:\\s*(true|false)");
  const std::regex has_position_re("\\\"has_position\\\"\\s*:\\s*(true|false)");
  const std::regex time_re("\\\"time\\\"\\s*:\\s*([0-9]+)");
  const std::regex close_re("\\\"close\\\"\\s*:\\s*([-+0-9.eE]+)");
  const std::regex open_re("\\\"open\\\"\\s*:\\s*([-+0-9.eE]+)");
  const std::regex sleep_re("\\\"seconds\\\"\\s*:\\s*([-+0-9.eE]+)");

  while (std::getline(std::cin, line)) {
    if (line.empty()) {
      continue;
    }

    std::smatch m;
    std::string request_id;
    std::string protocol_version = "1";
    std::string symbol;

    double threshold = 0.0;
    int min_bars = 2;
    int cooldown_bars = 0;
    bool invert = false;
    bool has_position = false;

    if (std::regex_search(line, m, request_id_re)) {
      request_id = m[1].str();
    }
    if (std::regex_search(line, m, proto_re)) {
      protocol_version = m[1].str();
    }
    if (std::regex_search(line, m, symbol_re)) {
      symbol = m[1].str();
    }
    if (std::regex_search(line, m, threshold_re)) {
      try {
        threshold = std::stod(m[1].str());
      } catch (...) {
        threshold = 0.0;
      }
    }
    if (std::regex_search(line, m, min_bars_re)) {
      try {
        min_bars = std::stoi(m[1].str());
      } catch (...) {
        min_bars = 2;
      }
    }
    if (std::regex_search(line, m, cooldown_bars_re)) {
      try {
        cooldown_bars = std::stoi(m[1].str());
      } catch (...) {
        cooldown_bars = 0;
      }
    }
    if (std::regex_search(line, m, invert_re)) {
      invert = (m[1].str() == "true");
    }
    if (std::regex_search(line, m, has_position_re)) {
      has_position = (m[1].str() == "true");
    }

    if (symbol.empty()) {
      symbol = "__default__";
    }

    if (request_id.empty()) {
      request_id = "gen-" + std::to_string(unix_ts()) + "-" +
                   std::to_string(next_generated_request_id());
    }
    long long proto_i = 1;
    try {
      proto_i = std::stoll(protocol_version);
    } catch (...) {
      proto_i = -1;
    }
    if (proto_i <= 0) {
      write_error("invalid_protocol_version", request_id, protocol_version);
      continue;
    }
    if (!std::regex_search(line, m, type_re)) {
      write_error("missing_type", request_id, protocol_version);
      continue;
    }

    const std::string type = m[1].str();

    if (type == "hello") {
      write_line("{\"ok\":true,\"type\":\"hello\",\"ts\":" +
                 std::to_string(unix_ts()) +
                 ",\"protocol_version\":" + protocol_version +
                 ",\"request_id\":\"" + json_escape(request_id) + "\"" +
                 ",\"capabilities\":{" + "\"engine\":\"cpp_demo\"," +
                 "\"supported_types\":[\"hello\",\"ping\",\"sleep\",\"crash\","
                 "\"echo\",\"compute_signals\"]," +
                 "\"features\":{\"strict_request_id\":true,\"json_parser\":"
                 "\"regex\"}" +
                 "}}");
      continue;
    }

    if (type == "ping") {
      write_line(
          "{\"ok\":true,\"type\":\"pong\",\"ts\":" + std::to_string(unix_ts()) +
          ",\"protocol_version\":" + protocol_version + ",\"request_id\":\"" +
          json_escape(request_id) + "\"}");
      continue;
    }

    if (type == "sleep") {
      double seconds = 0.0;
      if (std::regex_search(line, m, sleep_re)) {
        try {
          seconds = std::stod(m[1].str());
        } catch (...) {
          seconds = 0.0;
        }
      }
      if (seconds > 0) {
        std::this_thread::sleep_for(std::chrono::milliseconds(
            static_cast<long long>(seconds * 1000.0)));
      }
      write_line("{\"ok\":true,\"type\":\"slept\",\"seconds\":" +
                 std::to_string(seconds) +
                 ",\"protocol_version\":" + protocol_version +
                 ",\"request_id\":\"" + json_escape(request_id) + "\"}");
      continue;
    }

    if (type == "crash") {
      return 1;
    }

    if (type == "echo") {
      write_line("{\"ok\":true,\"type\":\"echo\""
                 ",\"protocol_version\":" +
                 protocol_version + ",\"request_id\":\"" +
                 json_escape(request_id) + "\"}");
      continue;
    }

    if (type == "compute_signals") {
      bool buy = false;
      bool sell = false;
      double change = 0.0;
      bool has_change = false;
      std::string reason = "no_signal";

      auto closes = extract_numbers(line, close_re);
      if (closes.size() < 2) {
        closes = extract_numbers(line, open_re);
      }

      std::vector<double> times_d = extract_numbers(line, time_re);
      std::vector<long long> times;
      times.reserve(times_d.size());
      for (double v : times_d) {
        times.push_back(static_cast<long long>(v));
      }

      bool in_cooldown = false;
      long long cooldown_left = 0;
      if (cooldown_bars > 0 && !times.empty()) {
        auto it = last_signal_bar_time_by_symbol.find(symbol);
        if (it != last_signal_bar_time_by_symbol.end()) {
          const long long prev = it->second;
          for (size_t i = 0; i < times.size(); i++) {
            if (times[i] == prev) {
              const long long bars_since =
                  static_cast<long long>((times.size() - 1) - i);
              if (bars_since <= static_cast<long long>(cooldown_bars)) {
                in_cooldown = true;
                cooldown_left =
                    static_cast<long long>(cooldown_bars) - bars_since;
                reason = "cooldown";
              }
              break;
            }
          }
        }
      }

      if (!in_cooldown &&
          closes.size() >= static_cast<size_t>(std::max(2, min_bars))) {
        const double p1 = closes[closes.size() - 2];
        const double p2 = closes[closes.size() - 1];
        if (p1 != 0.0) {
          change = (p2 - p1) / p1;
        }
        has_change = true;
        if (change > threshold) {
          buy = true;
          reason = "buy_threshold";
        } else if (change < (-threshold)) {
          sell = true;
          reason = "sell_threshold";
        } else {
          reason = "threshold_not_met";
        }
      } else if (!in_cooldown) {
        reason = "insufficient_bars";
      }

      if (invert && (buy || sell)) {
        const bool tmp = buy;
        buy = sell;
        sell = tmp;
        reason = "inverted_" + reason;
      }

      const bool actionable = (buy && !has_position) || (sell && has_position);
      if ((buy || sell) && !actionable) {
        buy = false;
        sell = false;
        reason = "not_actionable";
      }
      if ((buy || sell) && !times.empty()) {
        last_signal_bar_time_by_symbol[symbol] = times.back();
      }

      write_line(
          "{\"ok\":true,\"type\":\"compute_signals\",\"buy\":" +
          to_json_bool(buy) + ",\"sell\":" + to_json_bool(sell) +
          ",\"reason\":\"" + json_escape(reason) + "\"" +
          ",\"change\":" + (has_change ? std::to_string(change) : "null") +
          ",\"threshold\":" + std::to_string(threshold) + ",\"in_cooldown\":" +
          to_json_bool(in_cooldown) + ",\"cooldown_left\":" +
          (in_cooldown ? std::to_string(cooldown_left) : "null") +
          ",\"ts\":" + std::to_string(unix_ts()) +
          ",\"protocol_version\":" + protocol_version + ",\"request_id\":\"" +
          json_escape(request_id) + "\"}");
      continue;
    }

    write_error("unknown_type", request_id, protocol_version);
  }

  return 0;
#endif
}
