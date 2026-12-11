import 'dart:async';
import 'dart:html' as html;

import 'sse_decoder.dart';

/// 流式请求失败。status=0 表示网络层错误（连接失败 / 超时 / 中断）。
class StreamHttpException implements Exception {
  final int status;
  final String body;
  StreamHttpException(this.status, this.body);

  @override
  String toString() => 'StreamHttpException($status)';
}

/// Web 端：package:http 的 BrowserClient 会把整个响应体缓冲完再返回，
/// 拿不到增量（表现为「还是一次性出现」）。所以这里直接用 XHR 的
/// readyState=LOADING 阶段读取 responseText，边到边解析 SSE。
Future<String> streamChat({
  required Uri uri,
  required Map<String, String> headers,
  required String body,
  required Duration timeout,
  void Function(String delta)? onDelta,
}) {
  final completer = Completer<String>();
  final out = StringBuffer();
  final sse = SseDecoder();
  final xhr = html.HttpRequest();
  var consumed = 0;
  Timer? guard;

  void completeError(int status, String text) {
    guard?.cancel();
    if (!completer.isCompleted) {
      completer.completeError(StreamHttpException(status, text));
    }
  }

  void feed(String text) {
    if (text.length <= consumed) return;
    final chunk = text.substring(consumed);
    consumed = text.length;
    sse.addChunk(chunk, (data) {
      final d = extractDelta(data);
      if (d != null) {
        out.write(d);
        onDelta?.call(d);
      }
    });
  }

  xhr
    ..open('POST', uri.toString())
    ..responseType = 'text';
  headers.forEach((k, v) => xhr.setRequestHeader(k, v));

  xhr.onProgress.listen((_) {
    if (xhr.readyState == html.HttpRequest.LOADING) {
      final t = xhr.responseText;
      if (t is String) feed(t);
    }
  });

  xhr.onLoadEnd.listen((_) {
    guard?.cancel();
    final status = xhr.status ?? 0;
    final t = xhr.responseText;
    if (status != 200) {
      completeError(status, t is String ? t : '');
      return;
    }
    if (t is String) feed(t);
    if (!completer.isCompleted) completer.complete(out.toString());
  });

  xhr.onError.listen((_) => completeError(0, ''));

  guard = Timer(timeout, () {
    try {
      xhr.abort();
    } catch (_) {}
    completeError(0, '');
  });

  try {
    xhr.send(body);
  } catch (_) {
    completeError(0, '');
  }
  return completer.future;
}