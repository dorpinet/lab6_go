# Практична робота № 6
 
Тема: комунікація в реальному часі засобами SSE та WebSockets.
 
Опис: сервіс моніторингу та оперативного зв'язку реального часу (Real-Time Operations Gateway) на Go. Сервіс поєднує однонапрямлений стрім системних метрик через Server-Sent Events та повнодуплексний WebSocket-чат на базі патерну Hub з тематичними кімнатами і Heartbeat (Ping/Pong). Для перевірки є статична вебсторінка.
 
## Встановлення та запуск
 
```bash
git clone https://github.com/dorpinet/lab6_go.git
cd lab6_go
go mod download
go run .
```
 
Сервер запускається за адресою: http://localhost:8080
 
Вимоги: Go 1.22 або новіша версія.
 
Перевірка SSE у терміналі (у PowerShell потрібно саме `curl.exe`):
 
```bash
curl.exe -N http://localhost:8080/api/v1/metrics/stream
```
 
Перевірка WebSocket через термінал:
 
```bash
npx wscat -c "ws://localhost:8080/api/v1/ws?room=alerts"
```
 
Перевірка у браузері: відкрити http://localhost:8080 у кількох вкладках.
 
## Як створено проєкт
 
```bash
mkdir lab6_go
cd lab6_go
go mod init lab6_go
go get github.com/gorilla/websocket
```
 
![Ініціалізація модуля та встановлення gorilla/websocket](screenshots/Screenshot%202026-12-02%20175429.png)
 
## Структура
 
```
lab6_go/
├── go.mod
├── go.sum
├── main.go
├── hub.go
├── client.go
├── web/
│   └── index.html
└── screenshots/
```
 
| Файл | Призначення |
|---|---|
| main.go | точка входу, SSE-обробник метрик, маршрути, роздача статичних файлів |
| hub.go | структура Hub, структура повідомлення Msg, диспетчер `run()` |
| client.go | структура Client, `readPump`, `writePump`, `serveWs`, Heartbeat |
| web/index.html | вебклієнт: панель телеметрії (SSE) та чат із вибором кімнати (WebSocket) |
 
## Ендпоінти
 
| Метод | Шлях | Опис | Статуси |
|---|---|---|---|
| GET | /api/v1/metrics/stream | потік метрик через SSE (раз на секунду) | 200, 500 |
| GET | /api/v1/ws?room=name | апгрейд до WebSocket, підключення до кімнати (за замовчуванням `general`) | 101, 400 |
| GET | / | статична сторінка з `web/index.html` | 200 |
 
## Реалізація
 
**Рівень 1 (SSE):**
- зареєстровано маршрут `GET /api/v1/metrics/stream`;
- через приведення `w.(http.Flusher)` перевіряється підтримка потокового виведення, інакше повертається 500;
- виставляються заголовки `Content-Type: text/event-stream`, `Cache-Control: no-cache`, `Connection: keep-alive`;
- `time.NewTicker(time.Second)` щосекунди збирає час сервера, `runtime.NumGoroutine()` та `runtime.MemStats` (поле `Alloc` у КБ);
- метрики серіалізуються в JSON і надсилаються у форматі `data: {...}\n\n`, після кожного запису викликається `Flush()`;
- обробник слухає `r.Context().Done()`: при розриві з'єднання клієнтом таймер зупиняється через `defer tick.Stop()` і горутина завершується без витоків.
![Потік SSE у curl](screenshots/Screenshot%202026-12-02%20180804.png)
 
**Рівень 2 (WebSocket + Hub):**
- підключено `github.com/gorilla/websocket`, `websocket.Upgrader` з `CheckOrigin`, що дозволяє будь-які домени;
- структура `Hub` містить мапу `clients map[*Client]bool` та канали `bcast`, `reg`, `unreg`;
- метод `run()` працює в окремій горутині, запущеній у `main()`, і через `select` обробляє реєстрацію, видалення клієнта (із закриттям його каналу `send`) та розсилку повідомлень;
- структура `Client` має посилання на Hub, з'єднання `*websocket.Conn` і буферизований канал `send` на 256 повідомлень;
- `readPump` у циклі читає повідомлення через `ReadMessage()` і передає їх у `hub.bcast`, при помилці читання дереєструє клієнта і закриває сокет;
- `writePump` бере повідомлення з `client.send` і пише їх у сокет через `WriteMessage`, тому запис у з'єднання виконує лише одна горутина;
- `serveWs` робить апгрейд, створює клієнта, реєструє його в Hub, запускає `writePump` в окремій горутині та блокуюче викликає `readPump`.
**Рівень 3 (кімнати, Heartbeat, вебклієнт):**
- до `Client` додано поле `room`, назва кімнати береться з query-параметра `room`, а якщо його немає, призначається `general`;
- повідомлення описано структурою `Msg` з полями `room`, `from`, `text`, яка серіалізується в JSON;
- Hub надсилає повідомлення лише тим клієнтам, у яких `room` збігається з кімнатою відправника, і логує кількість отримувачів;
- `writePump` має тикер на 30 секунд і надсилає `PingMessage`;
- `readPump` ставить `SetReadDeadline` на 60 секунд, а `SetPongHandler` продовжує дедлайн при кожному Pong; якщо клієнт мовчить довше, цикл читання завершується і "завислий" сокет закривається;
- `web/index.html` містить блок телеметрії на `EventSource` та блок чату на `WebSocket` з вибором кімнати, полем введення та вікном логу;
- статичні файли віддаються через `http.FileServer(http.Dir("web"))`.
## Результати
 
Консоль сервера: запуск, підключення клієнтів, розсилка повідомлень у кімнаті `general`, Heartbeat:
 
![Консоль сервера](screenshots/Screenshot%202026-12-02%20180701.png)
 
Вебсторінка: телеметрія оновлюється щосекунди, чат підключено до кімнати `general`:
 
![Вебсторінка, кімната general](screenshots/Screenshot%202026-12-02%20180600.png)
 
![Повідомлення у кімнаті general](screenshots/Screenshot%202026-12-02%20180617.png)
 
### Демонстрація кімнат
 
Дві вкладки підключено до кімнати `alerts`, третя до `general`:
 
![Вкладка, підключена до alerts](screenshots/Screenshot%202026-12-02%20180917.png)
 
Повідомлення, надіслане в `alerts`, отримала вкладка з тієї ж кімнати:
 
![Кімната alerts](screenshots/Screenshot%202026-12-02%20180943.png)
 
Повідомлення, надіслане в `general`, з'явилося лише у вкладці цієї кімнати:
 
![Кімната general](screenshots/Screenshot%202026-12-02%20180947.png)
 
Історія чату у вкладці, яку перепідключили з `general` до `alerts`:
 
![Перепідключення між кімнатами](screenshots/Screenshot%202026-12-02%20180941.png)
 
Консоль сервера після тесту: `notified clients in [alerts]: 2` та `notified clients in [general]: 1`, тобто повідомлення не перетинаються між кімнатами. Також видно `ping sent` та `pong from`:
 
![Консоль сервера, кімнати і Heartbeat](screenshots/Screenshot%202026-12-02%20181011.png)
 
Підключення через термінальний клієнт wscat:
 
![wscat](screenshots/Screenshot%202026-12-02%20181149.png)
 
## Приклад виведення сервера
 
```
=== Realtime gateway (SSE & WebSockets) ===
[SERVER] ws hub is running
[SERVER] listening on :8080
[SSE] new telemetry client: [::1]:63913
[WS] new client in room [general]: [::1]:62752
[HUB] [room: general] got message: "бебебебебе"
[HUB] notified clients in [general]: 1
[HEARTBEAT] ping sent to [::1]:62752
[HEARTBEAT] pong from [::1]:62752
[WS] new client in room [alerts]: [::1]:54946
[WS] new client in room [alerts]: [::1]:61515
[HUB] [room: alerts] got message: "ещкере"
[HUB] notified clients in [alerts]: 2
[SSE] client [::1]:57165 left, cleaned up
```
 
Приклад відповіді SSE (`curl.exe -N`):
 
```
data: {"time":"2026-12-02T18:07:43+02:00","goroutines":8,"alloc_kb":1318}
 
data: {"time":"2026-12-02T18:07:44+02:00","goroutines":8,"alloc_kb":1319}
```
 
Приклад повідомлення WebSocket (JSON):
 
```json
{"room":"alerts","from":"[::1]:54946","text":"ещкере"}
```
 
# Висновки
 
Під час роботи розроблено сервіс реального часу, який поєднує два способи передачі даних. Для однонапрямленої доставки телеметрії використано Server-Sent Events: `http.Flusher` дозволяє виштовхувати дані клієнту без закриття відповіді, а відстеження `r.Context().Done()` разом із `ticker.Stop()` гарантує, що після відключення клієнта горутина завершується і не витікає. Для двосторонньої комунікації використано WebSocket на бібліотеці gorilla/websocket та патерн Hub: єдина горутина-диспетчер керує реєстрацією клієнтів і розсилкою через канали, а обробку кожного з'єднання розділено на `readPump` і `writePump`, оскільки `websocket.Conn` не підтримує одночасний запис із кількох горутин. Реалізовано тематичні кімнати з маршрутизацією повідомлень лише в межах кімнати відправника та механізм Heartbeat на основі Ping/Pong із дедлайном читання, який закриває "завислі" з'єднання. Роботу всіх рівнів перевірено через curl, wscat та вебсторінку у кількох вкладках браузера.
 
