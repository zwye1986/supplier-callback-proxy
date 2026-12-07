package com.aifuli.callback;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import okhttp3.Protocol;
import okhttp3.mockwebserver.Dispatcher;
import okhttp3.mockwebserver.MockResponse;
import okhttp3.mockwebserver.MockWebServer;
import okhttp3.mockwebserver.RecordedRequest;
import okhttp3.mockwebserver.SocketPolicy;
import okhttp3.tls.HandshakeCertificates;
import okhttp3.tls.HeldCertificate;
import okio.Buffer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.http.MediaType;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.junit.jupiter.api.extension.ExtendWith;

import java.io.ByteArrayOutputStream;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyStore;
import java.time.Duration;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.zip.GZIPOutputStream;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@ExtendWith(OutputCaptureExtension.class)
class SzCardProxyContractTest {
    private static final String INGRESS = "/api/szNotifyUrl";
    private static final String RESOLVE = "/internal/supplier-callback-routes/resolve";
    private static final String TRACE = "proxy-test-trace-8";
    private static final String TOKEN_HEADER = "X-Supplier-Callback-Route-Token";
    private static final String CARD_TOKEN = "fixture-cardshop-never-in-production";
    private static final String HUB_TOKEN = "fixture-supply-hub-never-in-production";
    private static final String BODY = "{ \"euserOrderNo\":\"0007\",\n \"orderNo\":\"Ext-雪\", \"sign\":\"never-log-this-sign\" }";
    private static final String TYPE = "application/json;charset=UTF-8";
    private static final HttpClient HTTP = HttpClient.newHttpClient();
    private static final MockWebServer CARD = new MockWebServer();
    private static final MockWebServer HUB = new MockWebServer();
    private static final String TRUST_STORE = "javax.net.ssl.trustStore";
    private static Path testTrust;
    private static String originalTrust;

    @DynamicPropertySource
    static void upstreamProperties(DynamicPropertyRegistry registry) throws Exception {
        HeldCertificate cert = new HeldCertificate.Builder().commonName("localhost").addSubjectAlternativeName("localhost").build();
        var server = new HandshakeCertificates.Builder().heldCertificate(cert).build();
        // 用临时测试 CA 验证 HTTPS；应用不接受 HTTP 或跳过证书校验的配置。
        var store = KeyStore.getInstance("JKS");
        store.load(null, null);
        store.setCertificateEntry("fixture", cert.certificate());
        testTrust = Files.createTempFile(Path.of("target"), "fixture-ca-", ".jks");
        try (var output = Files.newOutputStream(testTrust)) {
            store.store(output, new char[0]);
        }
        originalTrust = System.setProperty(TRUST_STORE, testTrust.toAbsolutePath().toString());
        // 分块传输属于 HTTP/1.1；中台夹具保留默认 HTTP/2 协商。
        CARD.setProtocols(List.of(Protocol.HTTP_1_1));
        CARD.useHttps(server.sslSocketFactory(), false);
        HUB.useHttps(server.sslSocketFactory(), false);
        CARD.start();
        HUB.start();
        registry.add("proxy.cardshop.origin", () -> CARD.url("/").toString());
        registry.add("proxy.supply-hub.origin", () -> HUB.url("/").toString());
        registry.add("proxy.cardshop.route-token", () -> CARD_TOKEN);
        registry.add("proxy.supply-hub.route-token", () -> HUB_TOKEN);
        registry.add("proxy.lookup-timeout-ms", () -> 1200);
        registry.add("proxy.forward-timeout-ms", () -> 1800);
        registry.add("proxy.max-inflight", () -> 1);
    }

    @AfterAll
    static void stop() throws Exception {
        CARD.close();
        HUB.close();
        if (originalTrust == null) System.clearProperty(TRUST_STORE);
        else System.setProperty(TRUST_STORE, originalTrust);
        if (testTrust != null) Files.deleteIfExists(testTrust);
    }

    @LocalServerPort
    int port;
    @Autowired
    ObjectMapper json;
    private int cardCount;
    private int hubCount;

    @BeforeEach
    void countRequests() {
        cardCount = CARD.getRequestCount();
        hubCount = HUB.getRequestCount();
    }

    @Test
    void routesToCardshopOnceAndRelaysFailAckWithoutLeakingPayloadOrCredentials(CapturedOutput output) throws Exception {
        CARD.enqueue(matched());
        HUB.enqueue(missing());
        byte[] ack = { 'f', 'a', 'i', 'l', '\n' };
        CARD.enqueue(new MockResponse().addHeader("Content-Type", "text/plain; charset=UTF-8")
                .setBody(new Buffer().write(ack)));

        var response = send(INGRESS, BODY.getBytes(UTF_8));

        assertThat(response.statusCode()).isEqualTo(200);
        assertThat(response.headers().allValues("trace-id")).containsExactly(TRACE);
        assertThat(response.headers().firstValue("Content-Type").map(MediaType::parseMediaType))
                .hasValue(MediaType.parseMediaType("text/plain; charset=UTF-8"));
        assertThat(response.body()).isEqualTo(ack);
        lookup(CARD, CARD_TOKEN, "Ext-雪");
        lookup(HUB, HUB_TOKEN, "Ext-雪");
        forwarded(CARD, INGRESS, BODY.getBytes(UTF_8));
        counts(2, 1);
        assertThat(output.getAll()).doesNotContain("never-log-this-sign", CARD_TOKEN, HUB_TOKEN, "Ext-雪")
                .contains("\"traceId\":\"" + TRACE + "\"", "\"callId\":", "\"elapsedMs\":");
    }

    @Test
    void hubUsesFrozenVersionAndRetainsLargeBodyAndNon200Ack() throws Exception {
        CARD.enqueue(missing());
        HUB.enqueue(decision("{\"decision\":\"MATCHED\",\"connectorVersionId\":\"12\"}"));
        byte[] ack = {0, (byte) 0xff, 5};
        HUB.enqueue(new MockResponse().setResponseCode(429).addHeader("Content-Type", "application/octet-stream")
                .setBody(new Buffer().write(ack)));
        byte[] raw = Arrays.copyOf(BODY.getBytes(UTF_8), 1024 * 1024);
        Arrays.fill(raw, BODY.getBytes(UTF_8).length, raw.length, (byte) ' ');

        var response = send(INGRESS, raw);

        assertThat(response.statusCode()).isEqualTo(429);
        assertThat(response.headers().firstValue("Content-Type")).hasValue("application/octet-stream");
        assertThat(response.body()).isEqualTo(ack);
        lookup(CARD, CARD_TOKEN, "Ext-雪");
        lookup(HUB, HUB_TOKEN, "Ext-雪");
        forwarded(HUB, "/callbacks/suppliers/sz-card/12", raw);
        counts(1, 2);
    }

    @Test
    void http2EndStreamDoesNotValidateAnAckShorterThanItsDeclaredLength() throws Exception {
        CARD.enqueue(missing());
        HUB.enqueue(decision("{\"decision\":\"MATCHED\",\"connectorVersionId\":\"12\"}"));
        // 正常结束 HTTP/2 流，但只送出前缀；前缀本身刚好是成功文本。
        HUB.enqueue(new MockResponse().setBody("success").setHeader("Content-Length", "12"));

        var response = send(INGRESS, BODY.getBytes(UTF_8));

        assertThat(response.statusCode()).isEqualTo(502);
        assertThat(response.body()).isEmpty();
        lookup(CARD, CARD_TOKEN, "Ext-雪");
        lookup(HUB, HUB_TOKEN, "Ext-雪");
        forwarded(HUB, "/callbacks/suppliers/sz-card/12", BODY.getBytes(UTF_8));
        counts(1, 2);
    }

    @Test
    void relaysEncodedAckWithoutDecompressingOrRemovingContentEncoding() throws Exception {
        CARD.enqueue(matched());
        HUB.enqueue(missing());
        var buffer = new ByteArrayOutputStream();
        try (var gzip = new GZIPOutputStream(buffer)) {
            gzip.write("fail".getBytes(UTF_8));
        }
        byte[] ack = buffer.toByteArray();
        CARD.enqueue(new MockResponse().setChunkedBody(new Buffer().write(ack), 3)
                .addHeader("Content-Type", "text/plain").addHeader("Content-Encoding", "gzip"));

        var response = send(INGRESS, BODY.getBytes(UTF_8));

        assertThat(response.statusCode()).isEqualTo(200);
        assertThat(response.headers().firstValue("Content-Encoding")).hasValue("gzip");
        assertThat(response.body()).isEqualTo(ack);
        lookup(CARD, CARD_TOKEN, "Ext-雪");
        lookup(HUB, HUB_TOKEN, "Ext-雪");
        forwarded(CARD, INGRESS, BODY.getBytes(UTF_8));
        counts(2, 1);
    }

    @ParameterizedTest
    @ValueSource(strings = {
            "{\"euserOrderNo\":7}", "{\"euserOrderNo\":\"0007\",\"euserOrderNo\":\"7\"}",
            "{\"euserOrderNo\":\"0007\"}{}", "{\"euserOrderNo\":\" 0007\"}",
            "{\"euserOrderNo\":\"0007\",\"orderNo\":7}", "{\"euserOrderNo\":\"0007\",\"orderNo\":null}",
            "{\"euserOrderNo\":\"0007\",\"orderNo\":\"\"}", "{\"euserOrderNo\":\"0007\",\"orderNo\":\"\\u00a0A\"}"
    })
    void rejectsInvalidRoutingInputBeforeLookup(String raw) throws Exception {
        assertThat(send(INGRESS, raw.getBytes(UTF_8)).statusCode()).isEqualTo(400);
        counts(0, 0);
    }

    @Test
    void rejectsOversizeQueryWrongPathAndInvalidUtf8BeforeLookup() throws Exception {
        assertThat(send(INGRESS, new byte[1024 * 1024 + 1]).statusCode()).isEqualTo(413);
        assertThat(send(INGRESS + "?version=21", BODY.getBytes(UTF_8)).statusCode()).isEqualTo(400);
        assertThat(send(INGRESS + "JQ", BODY.getBytes(UTF_8)).statusCode()).isEqualTo(404);
        byte[] invalid = BODY.getBytes(UTF_8);
        invalid[1] = (byte) 0xC0;
        assertThat(send(INGRESS, invalid).statusCode()).isEqualTo(400);
        counts(0, 0);
    }

    @Test
    void twoExplicitDecisionsMustDisagree() throws Exception {
        for (boolean bothMatched : new boolean[]{true, false}) {
            CARD.enqueue(bothMatched ? matched() : missing());
            HUB.enqueue(bothMatched ? decision("{\"decision\":\"MATCHED\",\"connectorVersionId\":\"12\"}") : missing());
            assertThat(send(INGRESS, "{\"euserOrderNo\":\"0007\"}".getBytes(UTF_8)).statusCode())
                    .isEqualTo(bothMatched ? 409 : 404);
            lookup(CARD, CARD_TOKEN, null);
            lookup(HUB, HUB_TOKEN, null);
        }
        counts(2, 2);
    }

    @ParameterizedTest
    @ValueSource(strings = {"12", "\"01\"", "\"9223372036854775808\"", "\"0\"", "null"})
    void invalidVersionIsNotAMatchOrAMiss(String rawVersion) throws Exception {
        CARD.enqueue(matched());
        HUB.enqueue(decision("{\"decision\":\"MATCHED\",\"connectorVersionId\":" + rawVersion + "}"));
        assertThat(send(INGRESS, BODY.getBytes(UTF_8)).statusCode()).isEqualTo(502);
        lookup(CARD, CARD_TOKEN, "Ext-雪");
        lookup(HUB, HUB_TOKEN, "Ext-雪");
        counts(1, 1);
    }

    @ParameterizedTest
    @ValueSource(ints = {403, 404, 409, 500, 503})
    void lookupHttpErrorsDoNotAllowHealthySideToReceiveBusinessPost(int status) throws Exception {
        CARD.enqueue(matched());
        HUB.enqueue(missing().setResponseCode(status));
        assertThat(send(INGRESS, BODY.getBytes(UTF_8)).statusCode()).isEqualTo(502);
        lookup(CARD, CARD_TOKEN, "Ext-雪");
        lookup(HUB, HUB_TOKEN, "Ext-雪");
        counts(1, 1);
    }

    @Test
    void lookupsRunInParallelAndFullAdmissionDoesNotEnqueueAnotherPair() throws Exception {
        var arrived = new CountDownLatch(2);
        var release = new CountDownLatch(1);
        Dispatcher cardDispatcher = CARD.getDispatcher();
        Dispatcher hubDispatcher = HUB.getDispatcher();
        Dispatcher held = new Dispatcher() {
            @Override public MockResponse dispatch(RecordedRequest request) throws InterruptedException {
                arrived.countDown();
                return release.await(5, TimeUnit.SECONDS) ? missing() : new MockResponse().setResponseCode(500);
            }
        };
        CARD.setDispatcher(held);
        HUB.setDispatcher(held);
        try {
            var pending = HTTP.sendAsync(request(INGRESS, BODY.getBytes(UTF_8)), HttpResponse.BodyHandlers.ofByteArray());
            assertThat(arrived.await(3, TimeUnit.SECONDS)).isTrue();
            assertThat(send(INGRESS, BODY.getBytes(UTF_8)).statusCode()).isEqualTo(503);
            release.countDown();
            assertThat(pending.get(4, TimeUnit.SECONDS).statusCode()).isEqualTo(404);
            lookup(CARD, CARD_TOKEN, "Ext-雪");
            lookup(HUB, HUB_TOKEN, "Ext-雪");
            counts(1, 1);
        } finally {
            release.countDown();
            CARD.setDispatcher(cardDispatcher);
            HUB.setDispatcher(hubDispatcher);
        }
    }

    @Test
    void lookupDeadlinePreventsBusinessPostEvenWithAHealthyMatch() throws Exception {
        CARD.enqueue(matched());
        HUB.enqueue(new MockResponse().setSocketPolicy(SocketPolicy.NO_RESPONSE));
        assertThat(send(INGRESS, BODY.getBytes(UTF_8)).statusCode()).isEqualTo(502);
        lookup(CARD, CARD_TOKEN, "Ext-雪");
        lookup(HUB, HUB_TOKEN, "Ext-雪");
        counts(1, 1);
    }

    @Test
    void oversizedAckIsNotReturnedAsSuccessAndDoesNotTriggerReplay() throws Exception {
        CARD.enqueue(matched());
        HUB.enqueue(missing());
        CARD.enqueue(new MockResponse().setBody(new Buffer().write(new byte[64 * 1024 + 1])));

        assertThat(send(INGRESS, BODY.getBytes(UTF_8)).statusCode()).isEqualTo(502);
        lookup(CARD, CARD_TOKEN, "Ext-雪");
        lookup(HUB, HUB_TOKEN, "Ext-雪");
        forwarded(CARD, INGRESS, BODY.getBytes(UTF_8));
        counts(2, 1);
    }

    @Test
    void truncatedAckIsNotRetriedAndAnotherIngressDoesAFreshLookup() throws Exception {
        CARD.enqueue(matched());
        HUB.enqueue(missing());
        CARD.enqueue(new MockResponse().setBody("success").setSocketPolicy(SocketPolicy.DISCONNECT_DURING_RESPONSE_BODY));

        assertThat(send(INGRESS, BODY.getBytes(UTF_8)).statusCode()).isEqualTo(502);
        lookup(CARD, CARD_TOKEN, "Ext-雪");
        lookup(HUB, HUB_TOKEN, "Ext-雪");
        forwarded(CARD, INGRESS, BODY.getBytes(UTF_8));
        counts(2, 1);

        CARD.enqueue(matched());
        HUB.enqueue(missing());
        CARD.enqueue(new MockResponse().setBody("success"));
        assertThat(send(INGRESS, BODY.getBytes(UTF_8)).body()).isEqualTo("success".getBytes(UTF_8));
        lookup(CARD, CARD_TOKEN, "Ext-雪");
        lookup(HUB, HUB_TOKEN, "Ext-雪");
        forwarded(CARD, INGRESS, BODY.getBytes(UTF_8));
        counts(4, 2);
    }

    @ParameterizedTest
    @ValueSource(ints = {307, 503})
    void businessPostDoesNotFollowRedirectOrRetryAfterRetryAfterZero(int status) throws Exception {
        CARD.enqueue(matched());
        HUB.enqueue(missing());
        CARD.enqueue(new MockResponse().setResponseCode(status).setBody("not delivered")
                .addHeader("Location", HUB.url("/unapproved-target")).addHeader("Retry-After", "0"));
        assertThat(send(INGRESS, BODY.getBytes(UTF_8)).statusCode()).isEqualTo(status);
        lookup(CARD, CARD_TOKEN, "Ext-雪");
        lookup(HUB, HUB_TOKEN, "Ext-雪");
        forwarded(CARD, INGRESS, BODY.getBytes(UTF_8));
        counts(2, 1);
    }

    private static MockResponse decision(String body) {
        return new MockResponse().addHeader("Content-Type", "application/json").setBody(body);
    }

    private static MockResponse matched() { return decision("{\"decision\":\"MATCHED\"}"); }
    private static MockResponse missing() { return decision("{\"decision\":\"NOT_FOUND\"}"); }

    private HttpRequest request(String path, byte[] body) {
        return HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + path)).timeout(Duration.ofSeconds(7))
                .header("Content-Type", TYPE).header("trace-id", TRACE)
                .header(TOKEN_HEADER, "untrusted-token").header("Authorization", "Bearer untrusted")
                .header("X-Forwarded-Host", "untrusted.example").header("Forwarded", "for=192.0.2.1")
                .POST(HttpRequest.BodyPublishers.ofByteArray(body)).build();
    }

    private HttpResponse<byte[]> send(String path, byte[] body) throws Exception {
        return HTTP.send(request(path, body), HttpResponse.BodyHandlers.ofByteArray());
    }

    private void lookup(MockWebServer server, String token, String externalNo) throws Exception {
        var req = server.takeRequest(2, TimeUnit.SECONDS);
        assertThat(req).isNotNull();
        assertThat(req.getMethod()).isEqualTo("POST");
        assertThat(req.getPath()).isEqualTo(RESOLVE);
        assertThat(req.getHeader(TOKEN_HEADER)).isEqualTo(token);
        assertThat(req.getHeader("trace-id")).isEqualTo(TRACE);
        JsonNode expected = json.readTree("{\"supplier\":\"SZ_CARD\",\"merchantOrderNo\":\"0007\""
                + (externalNo == null ? "}" : ",\"supplierOrderNo\":\"Ext-雪\"}"));
        assertThat(json.readTree(req.getBody().readByteArray())).isEqualTo(expected);
    }

    private static void forwarded(MockWebServer server, String path, byte[] body) throws Exception {
        var req = server.takeRequest(2, TimeUnit.SECONDS);
        assertThat(req).isNotNull();
        assertThat(req.getMethod()).isEqualTo("POST");
        assertThat(req.getPath()).isEqualTo(path);
        assertThat(req.getHeader("Content-Type")).isEqualTo(TYPE);
        assertThat(req.getHeader("trace-id")).isEqualTo(TRACE);
        assertThat(req.getHeader(TOKEN_HEADER)).isNull();
        assertThat(req.getHeader("Authorization")).isNull();
        assertThat(req.getHeader("X-Forwarded-Host")).isNull();
        assertThat(req.getHeader("Forwarded")).isNull();
        assertThat(req.getBody().readByteArray()).isEqualTo(body);
    }

    private void counts(int card, int hub) {
        assertThat(CARD.getRequestCount() - cardCount).as("卡管实际请求数").isEqualTo(card);
        assertThat(HUB.getRequestCount() - hubCount).as("中台实际请求数").isEqualTo(hub);
    }
}
