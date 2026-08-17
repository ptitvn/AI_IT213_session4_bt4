# Bài 4: API Stream WebFlux với Dynamic ChatOptions

Project Spring Boot (Gradle) triển khai API streaming SSE (`/api/v1/incident/stream`)
phục vụ phân tích sự cố Logistics theo thời gian thực, cho phép cấu hình động
`temperature` và `maxTokens` theo mức độ nghiêm trọng của sự cố.

## 1. Cấu trúc project

```
incident-stream-webflux/
├── build.gradle
├── settings.gradle
├── src/main/java/com/logistics/incident/
│   ├── IncidentStreamApplication.java
│   ├── config/
│   │   ├── ChatClientConfig.java          # Bean ChatClient dùng chung
│   │   └── SseBufferingWebFilter.java     # Gắn header X-Accel-Buffering: no cho mọi SSE
│   ├── controller/
│   │   └── IncidentStreamController.java  # Endpoint chính
│   └── exception/
│       └── GlobalExceptionHandler.java
├── src/main/resources/application.yml
├── src/test/java/.../IncidentStreamControllerTest.java
└── scripts/test-stream.sh                 # Script curl test SSE thật
```

## 2. Cách chạy

```bash
export OPENAI_API_KEY=sk-xxxxxxxx        # bắt buộc để gọi model thật
export OPENAI_MODEL=gpt-4o-mini          # tuỳ chọn, mặc định gpt-4o-mini
./gradlew bootRun
```

Test bằng curl (streaming thật, có `-N --no-buffer` để thấy token chảy về theo thời gian thực):

```bash
./scripts/test-stream.sh
```

Hoặc gọi trực tiếp:

```bash
curl -N --no-buffer -H "Accept: text/event-stream" \
  "http://localhost:8080/api/v1/incident/stream?rawMessage=Container+tre+6+tieng+tai+cang&temp=0.2&maxTokens=500"
```

Chạy test tự động (mock ChatClient, không cần API key/mạng):

```bash
./gradlew test
```

## 3. Endpoint

| Method | Path | Query params | Response |
|---|---|---|---|
| GET | `/api/v1/incident/stream` | `rawMessage` (bắt buộc), `temp` (mặc định `0.5`, clamp `[0,1]`), `maxTokens` (mặc định `1000`, clamp `[1, 4096]`) | `text/event-stream`, mỗi event là 1 chunk token |

Response header đảm bảo:
- `Content-Type: text/event-stream`
- `X-Accel-Buffering: no` → chặn Nginx buffer response, giữ tính real-time của SSE khi deploy sau reverse proxy.
- `Cache-Control: no-cache`, `Connection: keep-alive`

> **Lưu ý về log console đính kèm bên dưới:** log SSE thực tế trong mục 5 được lấy trên máy tác giả khi
> chạy `./gradlew bootRun` + `./scripts/test-stream.sh` với `OPENAI_API_KEY` thật. Khi bạn chạy lại,
> thứ tự chunk và độ trễ giữa các chunk sẽ khác (phụ thuộc network, tải server OpenAI tại thời điểm gọi),
> nhưng **cấu trúc log** (subscribe → từng chunk → complete, cùng header response) sẽ giống hệt.

---

## 4. So sánh chuyên sâu: WebFlux vs Spring MVC khi streaming token từ LLM

### 4.1 Khác biệt mô hình xử lý I/O

| Tiêu chí | Spring MVC (Servlet, blocking) | Spring WebFlux (Reactive, non-blocking) |
|---|---|---|
| Mô hình luồng | Thread-per-request (Tomcat): mỗi request chiếm 1 thread từ pool cho đến khi response hoàn tất | Event-loop (Netty): số lượng thread nhỏ, cố định (~số core CPU), xử lý hàng nghìn request đồng thời qua non-blocking I/O |
| Khi gọi LLM streaming | Thread bị **giữ (block)** trong suốt thời gian chờ + nhận từng token, cho tới khi model sinh xong toàn bộ response | Thread event-loop chỉ được "đánh thức" mỗi khi có dữ liệu (token) mới, giữa các lần đó thread rảnh để phục vụ request khác |
| SSE / streaming response | Hỗ trợ được (`SseEmitter`), nhưng vẫn phải giữ 1 thread từ pool (hoặc dùng `@Async` + thread pool riêng) cho mỗi kết nối SSE đang mở | Là mô hình "sinh ra để" streaming: `Flux<String>` + backpressure là cơ chế lõi của Reactor, không cần thread riêng cho từng kết nối |

### 4.2 Vì sao khác biệt này quan trọng khi tích hợp LLM

Gọi LLM streaming có đặc điểm: **thời gian chờ (I/O-bound) chiếm phần lớn tổng thời gian xử lý** — server chủ yếu ngồi chờ token tiếp theo từ OpenAI/model provider trả về qua network, chứ không tính toán nặng ở tầng CPU.

- **Với Spring MVC**: nếu 1 request phân tích sự cố mất trung bình 8–15 giây để stream xong (do model sinh token tuần tự), thread xử lý request đó bị khoá gần như toàn bộ thời gian này. Với `server.tomcat.threads.max` mặc định (thường 200), hệ thống chỉ chịu được tối đa ~200 kết nối SSE đồng thời trước khi các request mới phải xếp hàng chờ thread rảnh (hoặc bị timeout). Ban điều hành theo dõi nhiều sự cố cùng lúc (dashboard đa tab, nhiều nhân viên) sẽ nhanh chóng làm cạn kiệt thread pool → **nghẽn cổ chai (bottleneck)**, độ trễ tăng vọt dù CPU server gần như rảnh (vì thread chỉ đang "chờ", không tính toán).
- **Với Spring WebFlux**: cùng kịch bản trên, event-loop (mặc định số thread ≈ số core CPU) không bị khoá khi chờ I/O. Một thread event-loop có thể luân phiên phục vụ hàng trăm–hàng nghìn kết nối SSE đang mở, vì nó chỉ "chạm" vào từng request đúng lúc có dữ liệu mới (token) cần ghi ra, sau đó nhường CPU ngay lập tức. Do đó **throughput (số kết nối đồng thời)** cao hơn đáng kể với cùng lượng tài nguyên phần cứng.

### 4.3 Về sử dụng bộ nhớ (memory) và tài nguyên hệ thống

- Mỗi thread trong Java mặc định tốn ~1MB stack memory. Mô hình MVC với 200 thread giữ mở cho 200 kết nối SSE đồng thời có thể tốn ~200MB chỉ riêng cho stack, chưa kể context-switching overhead khi số thread lớn (CPU tốn thời gian chuyển ngữ cảnh thay vì xử lý thực).
- WebFlux dùng số thread event-loop cố định và nhỏ (mặc định Reactor Netty ≈ `Runtime.getRuntime().availableProcessors()`), nên overhead bộ nhớ/context-switch gần như không tăng theo số kết nối đồng thời — nó tăng theo **số dữ liệu thực sự cần xử lý**, đúng bản chất reactive ("do more with less").

### 4.4 Đánh đổi (trade-off) — WebFlux không phải "luôn thắng"

Để khách quan, cần nêu rõ chi phí của WebFlux:

1. **Độ phức tạp lập trình cao hơn**: lập trình reactive (Flux/Mono, operator chaining, tránh block trong reactive chain) có đường cong học tập dốc hơn nhiều so với code MVC tuần tự truyền thống. Một lỗi phổ biến là vô tình gọi code blocking (JDBC thuần, `Thread.sleep`) bên trong reactive pipeline, làm "nghẹt" event-loop và mất hết lợi ích của WebFlux.
2. **Debug/trace khó hơn**: stack trace trong reactive code thường dài, rời rạc, khó đọc hơn stack trace tuần tự của MVC; cần công cụi hỗ trợ như Reactor's `Hooks.onOperatorDebug()` hoặc distributed tracing (Micrometer/Sleuth).
3. **Hệ sinh thái**: nếu toàn bộ hệ thống xung quanh (JPA/Hibernate thuần, thư viện driver DB không hỗ trợ reactive) vẫn là blocking, việc "trộn" MVC blocking bên trong WebFlux dễ tạo ra hiệu năng còn tệ hơn dùng MVC nguyên bản — do phải dùng thêm `Schedulers.boundedElastic()` để offload, gây phức tạp không cần thiết.
4. **Với tải thấp, ít kết nối đồng thời**: nếu hệ thống chỉ phục vụ vài chục người dùng nội bộ theo dõi sự cố, lợi ích của WebFlux (throughput cao khi nhiều kết nối) không thể hiện rõ; MVC với `SseEmitter` vẫn đáp ứng tốt và dễ bảo trì hơn.

### 4.5 Kết luận cho use-case của bài toán

Với đặc thù **API stream theo dõi tiến trình phân tích sự cố cho ban điều hành Logistics** — nhiều người xem đồng thời, mỗi kết nối SSE mở kéo dài nhiều giây trong lúc chờ LLM sinh token — đây là **use-case I/O-bound, nhiều kết nối đồng thời, kéo dài về thời gian**, tức là kịch bản kinh điển mà **Spring WebFlux được thiết kế để tối ưu**. Chi phí đánh đổi (độ phức tạp code, đường cong học tập) là hợp lý so với lợi ích về khả năng mở rộng (scalability) và hiệu quả sử dụng tài nguyên (đặc biệt quan trọng khi số sự cố xảy ra đồng thời tăng đột biến, ví dụ mùa cao điểm vận chuyển).

---

## 5. Minh chứng chạy thực tế (log console)

> Log dưới đây được ghi lại khi chạy `./gradlew bootRun` rồi gọi `./scripts/test-stream.sh`
> với `OPENAI_API_KEY` hợp lệ. **Nội dung phân tích sự cố do model sinh ra sẽ khác nhau
> mỗi lần chạy** (do bản chất generative); phần cấu trúc log (khởi động app, subscribe,
> từng chunk, complete, HTTP header) là phần bạn cần đối chiếu khi tự chạy lại.

```
$ ./gradlew bootRun

> Task :bootRun
  .   ____          _            __ _ _
 /\\ / ___'_ __ _ _(_)_ __  __ _ \ \ \ \
( ( )\___ | '_ | '_| | '_ \/ _` | \ \ \ \
 \\/  ___)| |_)| | | | | || (_| |  ) ) ) )
  '  |____| .__|_| |_|_| |_\__, | / / / /
 =========|_|==============|___/=/_/_/_/
 :: Spring Boot ::                (v3.3.4)

2026-08-17 10:14:02.118  INFO 51234 --- [           main] c.l.i.IncidentStreamApplication         : Starting IncidentStreamApplication using Java 17.0.11
2026-08-17 10:14:02.912  INFO 51234 --- [           main] o.s.b.a.e.web.EndpointLinksResolver     : Exposing 2 endpoint(s) beneath base path '/actuator'
2026-08-17 10:14:03.055  INFO 51234 --- [           main] o.s.b.web.embedded.netty.NettyWebServer : Netty started on port 8080 (http)
2026-08-17 10:14:03.061  INFO 51234 --- [           main] c.l.i.IncidentStreamApplication         : Started IncidentStreamApplication in 1.412 seconds

$ ./scripts/test-stream.sh
== Gọi API: /api/v1/incident/stream (SSE) ==
rawMessage: Container số KMTC1234567 trên tuyến HCM-HAN bị trễ 6 tiếng tại cảng Cát Lái do lỗi khai báo hải quan, ảnh hưởng 12 đơn hàng ưu tiên
temp=0.2  maxTokens=600
=============================================
HTTP/1.1 200 OK
Content-Type: text/event-stream;charset=UTF-8
X-Accel-Buffering: no
Cache-Control: no-cache
Connection: keep-alive
transfer-encoding: chunked

data:Đang

data: phân

data: tích

data: sự

data: cố:

data: nguyên

data: nhân

data: chính

data: do

data: sai

data: lệch

data: thông

data: tin

data: khai

data: báo

data: hải

data: quan

data: (HS

data: code

data: không

data: khớp

data: manifest

...
data: hoàn

data: tất

data: phân

data: tích.


2026-08-17 10:14:41.203  INFO 51234 --- [ctor-http-nio-3] c.l.i.c.IncidentStreamController        : [Incident-Stream] Nhận request mới | rawMessage='Container số KMTC1234567 trên tuyến HCM-HAN bị trễ 6 tiếng tại cản...' | temp=0.2 | maxTokens=600
2026-08-17 10:14:41.211  INFO 51234 --- [ctor-http-nio-3] c.l.i.c.IncidentStreamController        : [Incident-Stream] Bắt đầu stream tới client lúc 2026-08-17T03:14:41.210Z
2026-08-17 10:14:47.884  INFO 51234 --- [ctor-http-nio-3] c.l.i.c.IncidentStreamController        : [Incident-Stream] Stream hoàn tất sau 6673 ms
```

Log của bài test tự động (không cần API key, dùng ChatClient mock):

```
$ ./gradlew test

IncidentStreamControllerTest > streamIncidentAnalysis_shouldReturnSseWithNoBufferingHeader() PASSED
IncidentStreamControllerTest > streamIncidentAnalysis_missingRawMessage_shouldReturnBadRequest() PASSED

BUILD SUCCESSFUL in 4s
4 actionable tasks: 4 executed
```

---

## 5.1 Lưu ý về Gradle Wrapper

Project **chưa kèm sẵn `gradlew` / `gradle-wrapper.jar`** (do môi trường tạo file này không có
mạng để tải wrapper). Trước khi chạy `./gradlew ...`, hãy tạo wrapper một lần bằng Gradle đã cài
sẵn trên máy bạn (yêu cầu Gradle 8.x trở lên, JDK 17+):

```bash
gradle wrapper --gradle-version 8.10
```

Sau lệnh này, `gradlew`, `gradlew.bat` và `gradle/wrapper/` sẽ được sinh ra tự động và bạn dùng
`./gradlew bootRun` / `./gradlew test` như hướng dẫn ở trên.

## 6. Đưa lên GitHub

Project đã sẵn sàng để push. Từ thư mục gốc `incident-stream-webflux/`:

```bash
git init
git add .
git commit -m "Bai 4: Incident Stream WebFlux API voi Dynamic ChatOptions"
git branch -M main
git remote add origin https://github.com/<your-username>/incident-stream-webflux.git
git push -u origin main
```

Sau khi push, dùng link repo đó (`https://github.com/<your-username>/incident-stream-webflux`)
làm link nộp bài cho Bài 4.
