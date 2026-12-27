# Демонстрация сервиса TripGo

## 1. Создание поездки и конфликт занятого водителя

```bash
# создание
curl -sS -X POST localhost:8080/api/v1/trips \
  -H 'content-type: application/json' \
  -d '{"user_id":"5cb72c04-7650-45c9-a79b-bcdba0631e0c",
       "driver_id":"8860b315-ec86-42eb-a17c-7c163d721ff5",
       "start_point":{"latitude":59.9398,"longitude":30.3146},
       "end_point":{"latitude":59.9290,"longitude":30.3626},
       "price":1450}' | jq

# повтор на том же водителе — ожидаем 409 driver_busy
# получение HTTP
curl -sS localhost:8080/api/v1/trips/$TRIP_ID | jq
# получение gRPC
grpcurl -plaintext -d '{"trip_id":"'$TRIP_ID'"}' localhost:9091 tripgo.trip.v1.TripService/GetTrip
```

## 2. Сохранение и получение координат

```bash
# создать поездку, дальше не слать координаты
tripgoctl environment logs push-service

# слать координаты каждые 5 секунд — команд быть не должно
while true; do
  curl -sS -X POST localhost:8080/api/v1/trips/$TRIP_ID/positions \
    -H 'content-type: application/json' \
    -d "{\"coordinates\":{\"latitude\":59.93,\"longitude\":30.33},\"recorded_at\":\"$(date -u +%FT%TZ)\"}" > /dev/null
  sleep 5
done
```

## 3. Событие в Kafka

```bash
# событие о завершении
curl -sS -X POST localhost:8080/api/v1/trips/$TRIP_ID/finish

# найти событие в топике
timeout 2s docker exec tripgo-local-control-plane kubectl \
  -n tripgo-lab-04 exec redpanda-0 -- rpk topic consume trip.events.v1 \
  --brokers redpanda:9092 -o start --format '%v\n' | \
  jq -nc --arg id "$TRIP_ID" 'first(inputs | select(.trip_id == $id))'
```
