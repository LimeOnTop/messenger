# Messenger2 (Go + WebSocket)

Простой мессенджер на Go с использованием WebSocket.

## Запуск

1) Установите зависимости и соберите/запустите сервер:

```
cd /Users/k.shcheglov/VSCode/Messenger2
go mod tidy
go run ./cmd/server
```

Сервер по умолчанию слушает на `:8080`.

2) Откройте UI:

Откройте в браузере `http://localhost:8080/`.

Откройте вторую вкладку/браузер и отправляйте сообщения — они будут транслироваться всем подключённым клиентам в реальном времени.

## Аргументы запуска

```
go run ./cmd/server --addr :8080 --readbuf 1024 --writebuf 1024 --redis 127.0.0.1:6379 --kafka-brokers localhost:9092 --kafka-topic chat-messages --kafka-group chat-broadcasters
```

## Структура

- `cmd/server/main.go` — входная точка HTTP-сервера
- `internal/ws/` — хаб и клиент WebSocket
- `internal/http/routes.go` — маршруты HTTP и обработчик `/ws`
- `web/index.html` — простая веб-страница чата

## Примечания

- Для простоты любая проверка исходного домена (`CheckOrigin`) отключена. В продакшене ограничьте источники.
- Сервер отправляет ping и ждёт pong для поддержания соединений.
- UI автоматически переподключается при разрыве.

### Redis (история сообщений)

- Необязательно. Если указать `--redis host:port`, сервер будет сохранять последние сообщения в Redis (список `chat:recent`) и при подключении отдавать историю.
- Пример запуска Redis локально через Docker:

```
docker run -p 6379:6379 --name messenger2-redis -d redis:7-alpine
```

После запуска сервера с `--redis 127.0.0.1:6379` откройте две вкладки `http://localhost:8080/`, введите имя и общайтесь; история будет подгружаться при новом подключении.

### Kafka (масштабирование)

- При указании `--kafka-brokers host:port[,host2:port2]` сервер публикует все входящие сообщения в Kafka-топик и параллельно потребляет их, ретранслируя подключённым клиентам. Это позволяет горизонтально масштабировать — все инстансы читают из одного топика и синхронно рассылают сообщения своим WebSocket-клиентам.
- Пример локального запуска Kafka (Docker):

```
docker network create messenger2-net || true
docker run -d --name zookeeper --network messenger2-net -e ALLOW_ANONYMOUS_LOGIN=yes -p 2181:2181 bitnami/zookeeper:3.9
docker run -d --name kafka --network messenger2-net -e KAFKA_CFG_ZOOKEEPER_CONNECT=zookeeper:2181 -e ALLOW_PLAINTEXT_LISTENER=yes -e KAFKA_CFG_LISTENERS=PLAINTEXT://:9092 -e KAFKA_CFG_ADVERTISED_LISTENERS=PLAINTEXT://localhost:9092 -p 9092:9092 bitnami/kafka:3.7
```

Запуск сервера:

```
go run ./cmd/server --kafka-brokers localhost:9092
```

По умолчанию используются: `--kafka-topic chat-messages`, `--kafka-group chat-broadcasters`.

## Деплой с Nginx и systemd

В репозитории есть готовые файлы:

- `deploy/nginx/vhgd.ru.conf` — конфиг сайта для Nginx
- `deploy/systemd/messenger2.service` — unit для systemd

Шаги на сервере:

```
# Соберите и установите бинарь и конфиг
go build -o messenger2 ./cmd/server
sudo mv messenger2 /usr/local/bin/
sudo mkdir -p /etc/messenger2
sudo cp config.yaml /etc/messenger2/config.yaml

# Nginx
sudo apt update && sudo apt install -y nginx certbot python3-certbot-nginx
sudo cp deploy/nginx/vhgd.ru.conf /etc/nginx/sites-available/vhgd.ru
sudo ln -s /etc/nginx/sites-available/vhgd.ru /etc/nginx/sites-enabled/vhgd.ru
sudo nginx -t && sudo systemctl reload nginx
# (опционально) включить HTTPS
sudo certbot --nginx -d vhgd.ru -d www.vhgd.ru

# systemd
sudo cp deploy/systemd/messenger2.service /etc/systemd/system/messenger2.service
sudo systemctl daemon-reload
sudo systemctl enable messenger2
sudo systemctl start messenger2
sudo systemctl status messenger2
```

Убедитесь, что `http.addr` в `config.yaml` — `127.0.0.1:8080` (приложение слушает локально, наружу торчит Nginx).


