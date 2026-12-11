import 'dart:async';
import 'dart:convert';

import 'package:http/http.dart' as http;

import 'sse_decoder.dart';

/// 流式请求失败。status=0 表示网络层错误（连接失败 / 超时 / 中断）。
class StreamHttpException implements Exception {
  final int status;
  final String body;
  StreamHttpException(this.status, this.body);

  @override
  String toString() => 'StreamHttpException($status)';
}

/// 原生端（Android / Windows）：走 package:http 的流式响应。
Future<String> streamChat({
  required Uri uri,
  required Map<String, String> headers,
  required String body,
  required Duration timeout,
  void Function(String delta)? onDelta,
}) async {
  final req = http.Request('POST', uri)
    ..headers.addAll(headers)
    ..body = body;

  final http.StreamedResponse res;
  try {
    // 超时只约束「拿到响应头」这一段；生成本身可以远超这个时间。
    res = await http.Client().send(req).timeout(timeout);
  } on Exception {
    throw StreamHttpException(0, '');
  }

  if (res.statusCode != 200) {
    var text = '';
    try {
      text = await res.stream.bytesToString();
    } catch (_) {}
    throw StreamHttpException(res.statusCode, text);
  }

  final out = StringBuffer();
  final sse = SseDecoder();
  try {
    await for (final chunk in res.stream.transform(utf8.decoder)) {
      sse.addChunk(chunk, (data) {
        final d = extractDelta(data);
        if (d != null) {
          out.write(d);
          onDelta?.call(d);
        }
      });
    }
  } on Exception {
    throw StreamHttpException(0, '');
  }
  return out.toString();
}