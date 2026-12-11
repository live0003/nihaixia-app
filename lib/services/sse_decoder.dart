import 'dart:convert';

/// OpenAI 兼容流式响应的 SSE 增量解析。
///
/// 两条约束决定了这里不能图省事：
/// 1. `chunk` 不保证按行/按事件切分，一个 `data:` 可能被拆在两次回调里；
/// 2. `\r\n` 与本机 llama.cpp 输出的 `\n` 都可能出现。
class SseDecoder {
  final StringBuffer _pending = StringBuffer();

  /// 追加一段原始文本，遇到完整的 `data:` 行就回调其载荷（已去掉前缀与空白）。
  void addChunk(String chunk, void Function(String data) onData) {
    if (chunk.isEmpty) return;
    _pending.write(chunk);
    var s = _pending.toString();
    var idx = s.indexOf('\n');
    while (idx >= 0) {
      final line = s.substring(0, idx).trimRight();
      s = s.substring(idx + 1);
      if (line.startsWith('data:')) {
        final data = line.substring(5).trim();
        if (data.isNotEmpty) onData(data);
      }
      idx = s.indexOf('\n');
    }
    _pending
      ..clear()
      ..write(s);
  }
}

/// 从一条 `data:` 载荷里取出增量文本；`[DONE]`、心跳、无内容的 role 帧一律返回 null。
String? extractDelta(String data) {
  if (data == '[DONE]') return null;
  try {
    final j = jsonDecode(data);
    if (j is! Map) return null;
    final choices = j['choices'];
    if (choices is! List || choices.isEmpty) return null;
    final first = choices[0];
    if (first is! Map) return null;

    // 流式：delta.content；个别实现会在一帧里给完整的 message.content。
    final delta = first['delta'];
    if (delta is Map) {
      final c = delta['content'];
      if (c is String && c.isNotEmpty) return c;
    }
    final message = first['message'];
    if (message is Map) {
      final c = message['content'];
      if (c is String && c.isNotEmpty) return c;
    }
  } catch (_) {
    // 半截 JSON / 非 JSON 心跳：丢弃即可，不打断整条流。
  }
  return null;
}