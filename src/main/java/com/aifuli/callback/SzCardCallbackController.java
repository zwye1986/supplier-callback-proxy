package com.aifuli.callback;

import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.ObjectReader;
import jakarta.annotation.PreDestroy;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import okhttp3.Call;
import okhttp3.HttpUrl;
import okhttp3.OkHttpClient;
import okhttp3.Protocol;
import okhttp3.Request;
import okhttp3.RequestBody;
import okio.BufferedSink;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RestController;

import java.io.IOException;
import java.io.InputStream;
import java.net.ProtocolException;
import java.net.Proxy;
import java.nio.ByteBuffer;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.FutureTask;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.Semaphore;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeoutException;
import java.util.regex.Pattern;

import static java.nio.charset.StandardCharsets.UTF_8;
import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.NANOSECONDS;

/** 年年卡固定入口，只查归属并单端透传；验签、幂等和结算仍属于原单系统。见 README「路由契约」。 */
@RestController
public class SzCardCallbackController {
    private static final Logger LOG = LoggerFactory.getLogger(SzCardCallbackController.class);
    private static final String CALLBACK = "/api/szNotifyUrl";
    private static final String RESOLVE = "/internal/supplier-callback-routes/resolve";
    private static final String HUB_CALLBACK = "/callbacks/suppliers/sz-card/";
    private static final String ROUTE_TOKEN = "X-Supplier-Callback-Route-Token";
    private static final String TRACE_HEADER = "trace-id";
    private static final String SUPPLIER = "SZ_CARD";
    private static final String NOT_FOUND = "NOT_FOUND";
    private static final String MATCHED = "MATCHED";
    private static final int MAX_CALLBACK_BYTES = 1024 * 1024; // 保留中台处理器的既有上限；不改变卡管侧 64 KiB。
    private static final int MAX_LOOKUP_BYTES = 4096;
    private static final int MAX_ACK_BYTES = 64 * 1024;
    private static final int MAX_MERCHANT_ORDER_LENGTH = 64;
    private static final int MAX_SUPPLIER_ORDER_LENGTH = 128;
    private static final int MAX_CONFIGURED_INFLIGHT = 256;
    private static final Pattern TRACE_ID = Pattern.compile("[A-Za-z0-9_-]{1,64}");
    private static final Pattern POSITIVE_LONG = Pattern.compile("[1-9][0-9]{0,18}");
    private static final Pattern TOKEN = Pattern.compile("[!-~]{32,512}");

    private final OkHttpClient client;
    private final HttpUrl cardshop;
    private final HttpUrl hub;
    private final String cardshopToken;
    private final String hubToken;
    private final int lookupTimeoutMs;
    private final int forwardTimeoutMs;
    private final Semaphore admission;
    private final ThreadPoolExecutor exchanges;
    private final ObjectMapper mapper;
    private final ObjectReader strictJson;

    public SzCardCallbackController(ObjectMapper mapper,
            @Value("${proxy.cardshop.origin:}") String cardshopOrigin,
            @Value("${proxy.supply-hub.origin:}") String hubOrigin,
            @Value("${proxy.cardshop.route-token:}") String cardshopToken,
            @Value("${proxy.supply-hub.route-token:}") String hubToken,
            @Value("${proxy.lookup-timeout-ms:0}") int lookupTimeoutMs,
            @Value("${proxy.forward-timeout-ms:0}") int forwardTimeoutMs,
            @Value("${proxy.max-inflight:0}") int maxInflight) {
        this.cardshop = internalOrigin(cardshopOrigin);
        this.hub = internalOrigin(hubOrigin);
        if (cardshop.equals(hub) || !TOKEN.matcher(cardshopToken).matches() || !TOKEN.matcher(hubToken).matches()
                || cardshopToken.equals(hubToken) || lookupTimeoutMs <= 0 || forwardTimeoutMs <= 0
                || maxInflight <= 0 || maxInflight > MAX_CONFIGURED_INFLIGHT) {
            throw new IllegalArgumentException("Proxy 上游、独立查询令牌或超时/并发配置无效");
        }
        this.client = new OkHttpClient.Builder().proxy(Proxy.NO_PROXY)
                .retryOnConnectionFailure(false).followRedirects(false).followSslRedirects(false).build();
        this.cardshopToken = cardshopToken;
        this.hubToken = hubToken;
        this.lookupTimeoutMs = lookupTimeoutMs;
        this.forwardTimeoutMs = forwardTimeoutMs;
        this.admission = new Semaphore(maxInflight);
        // DNS 等阻塞不一定随 Call.cancel 退出；工作线程和等待队列均有界，过期任务取消并移除。
        int workers = 2 * maxInflight;
        this.exchanges = new ThreadPoolExecutor(workers, workers, 0, MILLISECONDS,
                new ArrayBlockingQueue<>(workers), Thread.ofPlatform().name("callback-outbound-", 0).factory());
        this.mapper = mapper;
        this.strictJson = mapper.readerFor(JsonNode.class).with(JsonParser.Feature.STRICT_DUPLICATE_DETECTION)
                .with(DeserializationFeature.FAIL_ON_TRAILING_TOKENS);
    }

    /** 先完整取得 ACK，再写供应商响应；传输失败不会换目标或在本次入口请求内补投。 */
    @PostMapping(CALLBACK)
    public void receive(HttpServletRequest request, HttpServletResponse response) throws IOException {
        long started = System.nanoTime();
        var traceHeaders = Collections.list(request.getHeaders(TRACE_HEADER));
        String trace = traceHeaders.size() == 1 && TRACE_ID.matcher(traceHeaders.getFirst()).matches()
                ? traceHeaders.getFirst() : id();
        response.setHeader(TRACE_HEADER, trace);
        response.setHeader("Cache-Control", "no-store");
        boolean acquired = admission.tryAcquire();
        Ack ack = null;
        boolean written = false;
        try {
            ack = acquired ? route(request, trace) : Ack.rejected(HttpStatus.SERVICE_UNAVAILABLE, "SATURATED");
            response.setStatus(ack.status());
            if (ack.type() != null) response.setContentType(ack.type());
            if (ack.encoding() != null) response.setHeader("Content-Encoding", ack.encoding());
            if (ack.status() != 204 && ack.status() != 304) response.setContentLength(ack.body().length);
            response.getOutputStream().write(ack.body());
            response.flushBuffer();
            written = true;
        } finally {
            if (acquired) admission.release();
            var log = !written || (ack.status() >= 500 && acquired) ? LOG.atError()
                    : ack.status() >= 400 ? LOG.atWarn() : LOG.atInfo();
            log.addKeyValue("logType", "ACCESS").addKeyValue("traceId", trace).addKeyValue("httpMethod", "POST")
                    .addKeyValue("elapsedMs", elapsedMs(started));
            if (written) log.addKeyValue("httpStatus", ack.status());
            log.addKeyValue("outcome", written ? ack.outcome() : ack == null ? "SYSTEM_FAILED" : "RESPONSE_NOT_WRITTEN")
                    .log("[szCardCallback][年年卡入口处理结束]");
        }
    }

    private Ack route(HttpServletRequest request, String trace) {
        if (!CALLBACK.equals(request.getRequestURI()) || request.getQueryString() != null) {
            return Ack.rejected(HttpStatus.BAD_REQUEST, "INVALID_URI");
        }
        String type = request.getContentType();
        var encodings = Collections.list(request.getHeaders("Content-Encoding"));
        if (Collections.list(request.getHeaders("Content-Type")).size() != 1 || !jsonType(type)
                || encodings.size() > 1 || !encodings.isEmpty() && !identity(encodings.getFirst())) {
            return Ack.rejected(HttpStatus.UNSUPPORTED_MEDIA_TYPE, "INVALID_MEDIA_TYPE");
        }
        if (request.getContentLengthLong() > MAX_CALLBACK_BYTES) {
            return Ack.rejected(HttpStatus.PAYLOAD_TOO_LARGE, "BODY_TOO_LARGE");
        }

        byte[] raw;
        byte[] lookupBody;
        try {
            raw = request.getInputStream().readNBytes(MAX_CALLBACK_BYTES + 1);
            if (raw.length > MAX_CALLBACK_BYTES) return Ack.rejected(HttpStatus.PAYLOAD_TOO_LARGE, "BODY_TOO_LARGE");
            JsonNode body = strictJson.readValue(UTF_8.newDecoder().decode(ByteBuffer.wrap(raw)).toString());
            String merchantNo = body.path("euserOrderNo").textValue();
            JsonNode external = body.path("orderNo");
            if (!body.isObject() || !validOrderNo(merchantNo, MAX_MERCHANT_ORDER_LENGTH)
                    || !external.isMissingNode() && !validOrderNo(external.textValue(), MAX_SUPPLIER_ORDER_LENGTH)) {
                return Ack.rejected(HttpStatus.BAD_REQUEST, "INVALID_ROUTING_KEYS");
            }
            // 仅缺失 orderNo 才省略交叉核对键，不把显式空值降级成无外部号。
            Map<String, String> lookup = new LinkedHashMap<>();
            lookup.put("supplier", SUPPLIER);
            lookup.put("merchantOrderNo", merchantNo);
            if (!external.isMissingNode()) lookup.put("supplierOrderNo", external.textValue());
            lookupBody = mapper.writeValueAsBytes(lookup);
        } catch (IOException invalid) {
            // Jackson 的异常消息可能包含通知正文；这里不记录。
            return Ack.rejected(HttpStatus.BAD_REQUEST, "INVALID_BODY");
        }

        long lookupDeadline = System.nanoTime() + MILLISECONDS.toNanos(lookupTimeoutMs);
        Lookup card;
        Lookup supply;
        try (Pending cardCall = submit(cardshop, RESOLVE, lookupBody, "application/json", cardshopToken,
                    trace, "CARD_SHOP", "resolve", lookupDeadline, MAX_LOOKUP_BYTES);
             Pending hubCall = submit(hub, RESOLVE, lookupBody, "application/json", hubToken,
                    trace, "SUPPLY_HUB", "resolve", lookupDeadline, MAX_LOOKUP_BYTES)) {
            var cardReply = cardCall.await(lookupDeadline);
            var hubReply = hubCall.await(lookupDeadline);
            card = decision(cardReply, false);
            supply = decision(hubReply, true);
        } catch (IOException | ExecutionException | TimeoutException | RejectedExecutionException failure) {
            return Ack.rejected(HttpStatus.BAD_GATEWAY, "LOOKUP_UNAVAILABLE");
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            return Ack.rejected(HttpStatus.SERVICE_UNAVAILABLE, "INTERRUPTED_BEFORE_FORWARD");
        }

        if (card.matched() == supply.matched()) {
            return card.matched() ? Ack.rejected(HttpStatus.CONFLICT, "DUAL_MATCH")
                    : Ack.rejected(HttpStatus.NOT_FOUND, "NO_MATCH");
        }
        boolean toCard = card.matched();
        String target = toCard ? "CARD_SHOP" : "SUPPLY_HUB";
        LOG.atInfo().addKeyValue("logType", "BUSINESS").addKeyValue("traceId", trace)
                .addKeyValue("remoteSystem", target).addKeyValue("outcome", "UNIQUE_MATCH")
                .log("[szCardCallback][确认唯一回调目标]");
        long forwardStart = System.nanoTime();
        if (lookupDeadline - forwardStart <= 0) return Ack.rejected(HttpStatus.BAD_GATEWAY, "LOOKUP_UNAVAILABLE");
        long forwardDeadline = forwardStart + MILLISECONDS.toNanos(forwardTimeoutMs);
        try (Pending attempt = submit(toCard ? cardshop : hub, toCard ? CALLBACK : HUB_CALLBACK + supply.version(),
                raw, type, null, trace, target, "forward", forwardDeadline, MAX_ACK_BYTES)) {
            return attempt.await(forwardDeadline);
        } catch (RejectedExecutionException rejected) {
            return Ack.rejected(HttpStatus.SERVICE_UNAVAILABLE, "FORWARD_NOT_STARTED");
        } catch (ExecutionException | TimeoutException failure) {
            return Ack.rejected(HttpStatus.BAD_GATEWAY, "FORWARD_UNCONFIRMED");
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            return Ack.rejected(HttpStatus.BAD_GATEWAY, "FORWARD_UNCONFIRMED");
        }
    }

    private Lookup decision(Ack reply, boolean versionRequired) throws IOException {
        if (reply.status() != 200 || !jsonType(reply.type()) || !identity(reply.encoding())) {
            throw new IOException("INVALID_LOOKUP_RESPONSE");
        }
        JsonNode root = strictJson.readValue(UTF_8.newDecoder().decode(ByteBuffer.wrap(reply.body())).toString());
        if (root.isObject()) {
            String decision = root.path("decision").textValue();
            if (NOT_FOUND.equals(decision) && root.size() == 1) return new Lookup(false, null);
            if (MATCHED.equals(decision)) {
                if (!versionRequired && root.size() == 1) return new Lookup(true, null);
                String version = root.path("connectorVersionId").textValue();
                if (versionRequired && root.size() == 2 && version != null && POSITIVE_LONG.matcher(version).matches()
                        && (version.length() < 19 || version.compareTo(Long.toString(Long.MAX_VALUE)) <= 0)) {
                    return new Lookup(true, version);
                }
            }
        }
        throw new IOException("INVALID_LOOKUP_DECISION");
    }

    private Pending submit(HttpUrl origin, String path, byte[] bytes, String type, String token, String trace,
            String target, String action, long deadline, int maxResponseBytes) {
        var request = new Request.Builder().url(origin.resolve(path)).header("Content-Type", type)
                .header(TRACE_HEADER, trace).header("Accept-Encoding", "identity");
        if (token != null) request.header(ROUTE_TOKEN, token);
        // 即使对端以 503 + Retry-After: 0 等要求 follow-up，两类 POST 都只允许发送一次。
        request.post(new RequestBody() {
            @Override public okhttp3.MediaType contentType() { return null; } // 由已有原始 Content-Type header 提供。
            @Override public long contentLength() { return bytes.length; }
            @Override public boolean isOneShot() { return true; }
            @Override public void writeTo(BufferedSink sink) throws IOException { sink.write(bytes); }
        });
        Call call = client.newCall(request.build());
        call.timeout().deadlineNanoTime(deadline);
        var task = new FutureTask<>(() -> {
            if (deadline - System.nanoTime() <= 0) throw new TimeoutException();
            return exchange(call, trace, target, action, maxResponseBytes);
        });
        exchanges.execute(task);
        return new Pending(call, task);
    }

    private Ack exchange(Call call, String trace, String target, String action, int maxResponseBytes) {
        String callId = id();
        long started = System.nanoTime();
        LOG.atInfo().addKeyValue("logType", "REMOTE").addKeyValue("traceId", trace).addKeyValue("callId", callId)
                .addKeyValue("remoteSystem", target).addKeyValue("remoteAction", action).addKeyValue("attempt", 1)
                .addKeyValue("outcome", "REQUEST").log("[szCardCallbackRemote][发起外呼]");
        Integer status = null;
        try (var response = call.execute()) {
            status = response.code();
            var body = response.body();
            long length = body.contentLength();
            // HTTP/1.x 以断开连接标记结尾的响应无法与意外断开区分，不能把部分 ACK 当完整 ACK。
            if (length < 0 && (response.protocol() == Protocol.HTTP_1_1 || response.protocol() == Protocol.HTTP_1_0)
                    && !"chunked".equalsIgnoreCase(response.header("Transfer-Encoding"))) {
                throw new IOException("UNFRAMED_RESPONSE");
            }
            if (length > maxResponseBytes) throw new IOException("RESPONSE_TOO_LARGE");
            byte[] raw;
            try (InputStream input = body.byteStream()) {
                raw = input.readNBytes(maxResponseBytes + 1);
            }
            if (raw.length > maxResponseBytes) throw new IOException("RESPONSE_TOO_LARGE");
            // HTTP/2 正常结束流也可能少于声明长度；不能把恰好是成功文本或可解析 JSON 的前缀当成完整响应。
            if (length >= 0 && raw.length != length) throw new ProtocolException("RESPONSE_LENGTH_MISMATCH");
            var log = status >= 500 ? LOG.atError() : status >= 400 ? LOG.atWarn() : LOG.atInfo();
            log.addKeyValue("logType", "REMOTE").addKeyValue("traceId", trace).addKeyValue("callId", callId)
                    .addKeyValue("remoteSystem", target).addKeyValue("remoteAction", action).addKeyValue("attempt", 1)
                    .addKeyValue("httpStatus", status).addKeyValue("elapsedMs", elapsedMs(started))
                    .addKeyValue("outcome", "RESPONSE_RECEIVED").log("[szCardCallbackRemote][收到完整响应]");
            return new Ack(status, response.header("Content-Type"), response.header("Content-Encoding"), raw, "ACK_RELAYED");
        } catch (IOException failure) {
            LOG.atError().addKeyValue("logType", "REMOTE").addKeyValue("traceId", trace).addKeyValue("callId", callId)
                    .addKeyValue("remoteSystem", target).addKeyValue("remoteAction", action).addKeyValue("attempt", 1)
                    .addKeyValue("failureStage", status == null ? "REQUEST_OR_HEADERS" : "RESPONSE_BODY")
                    .addKeyValue("errorCode", failure.getClass().getSimpleName()).addKeyValue("elapsedMs", elapsedMs(started))
                    .addKeyValue("outcome", "EXCHANGE_FAILED").log("[szCardCallbackRemote][外呼未取得完整响应]");
            return Ack.rejected(HttpStatus.BAD_GATEWAY, "FORWARD_UNCONFIRMED");
        }
    }

    private static HttpUrl internalOrigin(String raw) {
        HttpUrl origin = HttpUrl.parse(raw);
        if (origin == null || !origin.isHttps() || !origin.encodedPath().equals("/") || origin.query() != null
                || origin.fragment() != null || !origin.username().isEmpty() || !origin.password().isEmpty()
                || "api.kalaiwang.com".equals(origin.host()) || "api.kalaiwang.com.".equals(origin.host())) {
            throw new IllegalArgumentException("Proxy 上游必须是可信内网 HTTPS 源站，不允许公网回调地址或路径");
        }
        return origin;
    }

    private static boolean identity(String encoding) { return encoding == null || "identity".equalsIgnoreCase(encoding); }

    private static boolean jsonType(String value) {
        if (value == null || !value.chars().allMatch(ch -> ch == '\t' || ch >= ' ' && ch <= '~')) return false;
        try {
            var type = MediaType.parseMediaType(value);
            return "application".equalsIgnoreCase(type.getType()) && "json".equalsIgnoreCase(type.getSubtype())
                    && (type.getCharset() == null || UTF_8.equals(type.getCharset()));
        } catch (IllegalArgumentException invalid) {
            return false;
        }
    }

    private static boolean validOrderNo(String value, int maxLength) {
        return value != null && !value.isEmpty() && value.codePointCount(0, value.length()) <= maxLength
                && !space(value.codePointAt(0)) && !space(value.codePointBefore(value.length()));
    }

    private static boolean space(int cp) {
        return Character.isWhitespace(cp) || Character.isSpaceChar(cp) || cp == 0x85; // 与双方只读契约一致，含 Unicode NEL。
    }

    private static String id() { return UUID.randomUUID().toString().replace("-", ""); }

    private static long elapsedMs(long start) { return NANOSECONDS.toMillis(System.nanoTime() - start); }

    @PreDestroy
    void stop() {
        exchanges.shutdownNow();
        client.connectionPool().evictAll();
    }

    private record Lookup(boolean matched, String version) { }

    private record Ack(int status, String type, String encoding, byte[] body, String outcome) {
        static Ack rejected(HttpStatus status, String outcome) {
            return new Ack(status.value(), null, null, new byte[0], outcome);
        }
    }

    private final class Pending implements AutoCloseable {
        private final Call call;
        private final FutureTask<Ack> task;

        private Pending(Call call, FutureTask<Ack> task) {
            this.call = call;
            this.task = task;
        }

        private Ack await(long deadline) throws ExecutionException, InterruptedException, TimeoutException {
            long remaining = deadline - System.nanoTime();
            if (remaining <= 0) throw new TimeoutException();
            Ack result = task.get(remaining, NANOSECONDS);
            // Future 可能在等待线程恢复时已完成，但此时已越过本次调用的绝对截止。
            if (deadline - System.nanoTime() <= 0) throw new TimeoutException();
            return result;
        }

        @Override public void close() {
            if (task.cancel(true)) {
                call.cancel();
                exchanges.remove(task);
            }
        }
    }
}
