#!/usr/bin/env bash
# Прогон сценариев платежа на поднятом стенде (docker compose up -d). Нужны curl, jq и .NET SDK 10
# (сценарий 14 переводит экземпляр процесса в путь отказа маленькой утилитой tools/move-to-reject.cs).
# Каждый сценарий — один и тот же процесс payment-process; поведение банка и FraudCheck
# задаёт поле emulate в запросе (заглушки внешних сервисов). Каждый запрос несёт свой Idempotency-Key.
set -euo pipefail
trap 'echo "$(date +%H:%M:%S)  сбой в строке $LINENO: $BASH_COMMAND" >&2' ERR
cd "$(dirname "$0")"

HOST_DIR=$PWD # каталог стенда в виде, понятном docker -v
COOKIES=$(mktemp -d)
case "$(uname -s)" in
  MINGW*|MSYS*) # Git Bash в Windows
    export MSYS_NO_PATHCONV=1    # пути внутри контейнеров не переводить в пути Windows
    HOST_DIR=$(pwd -W)
    COOKIES=$(cygpath -m "$COOKIES") # curl для Windows путь /tmp/... не поймёт
    jq() { command jq -b "$@"; } # jq для Windows иначе заканчивает строки на \r
    ;;
esac

API=${API:-http://localhost:3000}
OPERATE=${OPERATE:-http://localhost:8081}
TASKLIST=${TASKLIST:-http://localhost:8082}
REVIEW_PAUSE=${REVIEW_PAUSE:-15}     # сколько секунд задача ручной проверки висит открытой, чтобы её посмотреть в Tasklist
INCIDENT_PAUSE=${INCIDENT_PAUSE:-15} # сколько секунд инцидент висит в Operate до устранения
SUMMARY=results/scenarios.txt
# сценарии 24 и 29 замораживают сервисы: упавший прогон не должен оставить их на паузе
trap 'rm -rf "$COOKIES"; for s in fraud-check-service bank-integration-service payment-service; do docker unpause "$s" >/dev/null 2>&1 || true; done' EXIT
mkdir -p results

log() { printf '%s  %s\n' "$(date +%H:%M:%S)" "$*"; }

wait_for() { # описание, команда...
  local what=$1; shift
  for _ in $(seq 1 120); do "$@" >/dev/null 2>&1 && return 0; sleep 2; done
  log "не дождались: $what"; exit 1
}

zbctl() { docker compose --progress quiet run --rm -T deploy-process "zbctl $* --host zeebe --port 26500 --insecure"; }
# Контейнеры стенда останавливаются и запускаются командой docker по имени: docker compose start заново прогнал бы
# создание топиков kafka-topics, от которого зависят сервисы, и сдвинул бы время сценариев на десятки секунд.

new_key() {
  if command -v uuidgen >/dev/null; then uuidgen | tr 'A-Z' 'a-z'
  elif [ -r /proc/sys/kernel/random/uuid ]; then cat /proc/sys/kernel/random/uuid
  else od -An -tx1 -N16 /dev/urandom | tr -d ' \n' | sed -E 's/(.{8})(.{4})(.{4})(.{4})(.{12})/\1-\2-\3-\4-\5/'; fi
}

kafka_send() { # топик, ключ, тело — сообщение мимо сервисов, как его прислал бы сбойный отправитель
  printf '%s|%s\n' "$2" "$3" | docker compose exec -T kafka kafka-console-producer --bootstrap-server kafka:9092 \
    --topic "$1" --property parse.key=true --property 'key.separator=|' >/dev/null 2>&1
}

kafka_read() { # топик, начало ключа -> сообщения с этим ключом: заголовки, ключ, тело
  docker compose exec -T kafka kafka-console-consumer --bootstrap-server kafka:9092 --topic "$1" --from-beginning \
    --timeout-ms 5000 --property print.key=true --property print.headers=true 2>/dev/null | grep -F "$2" || true
}

post_payment() { # тело запроса, Idempotency-Key -> "HTTP-код ответ"
  curl -s -o "$COOKIES/response" -w '%{http_code}' -X POST "$API/payments" \
    -H 'Content-Type: application/json' -H "Idempotency-Key: $2" -d "$1"
  echo " $(cat "$COOKIES/response")"
}

start_payment() { # тело запроса[, Idempotency-Key] -> "paymentId processInstanceKey"
  local reply key=${2:-$(new_key)}
  for _ in 1 2 3; do # 503 — процесс не запущен: клиент повторяет запрос с тем же ключом
    reply=$(post_payment "$1" "$key")
    [ "${reply%% *}" = 503 ] || break
    log "  POST /payments: ${reply} — повтор с тем же ключом" >&2
    sleep 2
  done
  [ "${reply%% *}" = 202 ] || { log "POST /payments: ${reply}" >&2; exit 1; }
  with_process "$(echo "${reply#* }" | jq -r .paymentId)"
}

with_process() { # paymentId -> "paymentId processInstanceKey"; экземпляр записывает шаг «Создать платёж»
  local key
  for _ in $(seq 1 120); do
    key=$(curl -sf "$API/payments/$1" | jq -r '.processInstanceKey // empty')
    [ -n "$key" ] && { echo "$1 $key"; return 0; }
    sleep 0.5
  done
  log "  платёж $1 не появился" >&2
  exit 1
}

payment() { curl -sf "$API/payments/$1"; }

wait_final() { # paymentId -> итоговый статус платежа
  local status
  for _ in $(seq 1 240); do
    status=$(payment "$1" | jq -r '.payment.status' 2>/dev/null || true)
    case "$status" in COMPLETED|REJECTED) echo "$status"; return 0 ;; esac
    sleep 0.5
  done
  echo "TIMEOUT"
}

review_task() { # processInstanceKey -> id открытой задачи ручной проверки
  local id
  for _ in $(seq 1 60); do
    id=$(curl -sf -b "$COOKIES/tasklist" -X POST "$TASKLIST/v1/tasks/search" -H 'Content-Type: application/json' \
      -d "{\"state\":\"CREATED\",\"processInstanceKey\":\"$1\"}" | jq -r '.[0].id // empty')
    [ -n "$id" ] && { echo "$id"; return 0; }
    sleep 1
  done
  return 1
}

operator_decides() { # processInstanceKey, ALLOW|DENY — оператор demo берёт задачу в Tasklist и выбирает решение
  local task
  task=$(review_task "$1")
  log "  задача ручной проверки открыта: $TASKLIST/$task (demo/demo), решение через ${REVIEW_PAUSE} с"
  sleep "$REVIEW_PAUSE"
  tasklist_patch "$task/assign" '{"assignee":"demo","allowOverrideAssignment":true}'
  tasklist_patch "$task/complete" "{\"variables\":[{\"name\":\"reviewDecision\",\"value\":\"\\\"$2\\\"\"}]}"
  log "  оператор demo: $2"
}

tasklist_patch() { # путь задачи, тело — как кнопка в Tasklist: при сбое оператор нажимает ещё раз
  local code
  for attempt in 1 2 3 4 5; do
    code=$(curl -s -o "$COOKIES/tasklist-reply" -w '%{http_code}' -b "$COOKIES/tasklist" -X PATCH "$TASKLIST/v1/tasks/$1" \
      -H 'Content-Type: application/json' -d "$2")
    [ "$code" = 200 ] && return 0
    log "  Tasklist $1: HTTP $code $(head -c 160 "$COOKIES/tasklist-reply" | tr -s ' \n' ' '), повтор" >&2
    sleep 2
  done
  log "  Tasklist $1 не выполнен"; exit 1
}

active_incident() { # processInstanceKey -> "incidentKey jobKey"
  local found
  for _ in $(seq 1 120); do
    found=$(curl -sf -b "$COOKIES/operate" -X POST "$OPERATE/v1/incidents/search" -H 'Content-Type: application/json' \
      -d "{\"filter\":{\"processInstanceKey\":$1,\"state\":\"ACTIVE\"}}" | jq -r '.items[0] // empty | "\(.key) \(.jobKey)"')
    [ -n "$found" ] && { echo "$found"; return 0; }
    sleep 1
  done
  return 1
}

operate() { # путь, тело запроса -> ответ Operate API
  curl -sf -b "$COOKIES/operate" -X POST "$OPERATE$1" -H 'Content-Type: application/json' -d "$2"
}

active_element() { # processInstanceKey, id элемента схемы -> ключ активного экземпляра элемента
  local found
  for _ in $(seq 1 60); do
    found=$(operate /v1/flownode-instances/search "{\"filter\":{\"processInstanceKey\":$1,\"flowNodeId\":\"$2\",\"state\":\"ACTIVE\"}}" \
      | jq -r '.items[0].key // empty')
    [ -n "$found" ] && { echo "$found"; return 0; }
    sleep 1
  done
  return 1
}

payment_instances() { # paymentId -> ключи экземпляров payment-process по этому платежу
  local main
  main=$(operate /v1/process-instances/search '{"filter":{"bpmnProcessId":"payment-process"},"size":1000}' | jq -r '[.items[].key]')
  operate /v1/variables/search "{\"filter\":{\"name\":\"paymentId\",\"value\":\"\\\"$1\\\"\"},\"size\":100}" \
    | jq -r --argjson main "$main" '[.items[].processInstanceKey] | unique | map(select(. as $k | $main | index($k))) | .[]'
}

count_instances() { # функция поиска экземпляров, paymentId -> сколько их; Operate видит экземпляры с задержкой
  local n=0
  for _ in $(seq 1 60); do
    n=$("$1" "$2" | wc -l | tr -d ' ')
    [ "$n" -ge 1 ] && break
    sleep 1
  done
  sleep 5 # если бы второй экземпляр был, за это время Operate увидел бы и его
  "$1" "$2" | wc -l | tr -d ' '
}

refund_instances() { # paymentId -> ключи экземпляров post-factum-refund по этому платежу
  local refunds
  refunds=$(operate /v1/process-instances/search '{"filter":{"bpmnProcessId":"post-factum-refund"},"size":100}' | jq -r '[.items[].key]')
  operate /v1/variables/search "{\"filter\":{\"name\":\"paymentId\",\"value\":\"\\\"$1\\\"\"},\"size\":100}" \
    | jq -r --argjson refunds "$refunds" '[.items[].processInstanceKey] | unique | map(select(. as $k | $refunds | index($k))) | .[]'
}

wait_payment() { # paymentId, jq-условие над ответом GET /payments/{id}
  for _ in $(seq 1 240); do
    payment "$1" | jq -e "$2" >/dev/null 2>&1 && return 0
    sleep 0.5
  done
  log "  не дождались: $2"
  return 1
}

fraud_detected() { # paymentId[, emulate[, срок исполнения возврата, запас на расхождение часов]] -> HTTP-код
  local request
  request=$(jq -nc --argjson e "${2:-null}" --arg w "${3:-}" --arg m "${4:-}" \
    '{emulate: $e} + (if $w == "" then {} else {transferExecutionWindow: $w, clockSkewMargin: $m} end)')
  curl -s -o "$COOKIES/discard" -w '%{http_code}' -X POST "$API/payments/$1/fraud-detected" \
    -H 'Content-Type: application/json' -d "$request"
}

completed_payment() { # clientId, сумма -> paymentId проведённого платежа
  local ids
  ids=$(start_payment "$(body "$1" "$2" '{}')")
  wait_payment "${ids% *}" '.payment.status == "COMPLETED"' || exit 1
  echo "${ids% *}"
}

record_refund() { # №, сценарий, paymentId
  local refund key
  wait_payment "$3" '.refund.status == "REFUNDED" and .refund.recoveryStatus != "RECOVERY_PENDING" and .refund.recoveryStatus != null' || true
  refund=$(payment "$3" | jq -r '"\(.refund.status) / \(.refund.recoveryStatus) (удержано \(.refund.recoveredAmount), долг \(.refund.debtAmount))"')
  key=$(wait_refund_instance "$3")
  printf '%s\t%s\t%s\t%s\t%s\t-\t-\t-\n' "$1" "$2" "$3" "$key" "$refund" >> "$SUMMARY"
  log "  итог: $refund, процесс возврата $key"
}

wait_refund_instance() { # paymentId -> ключ экземпляра возврата (Operate видит его с задержкой)
  local key
  for _ in $(seq 1 60); do
    key=$(refund_instances "$1" | head -1)
    [ -n "$key" ] && { echo "$key"; return 0; }
    sleep 1
  done
  echo "-"
}

record() { # №, сценарий, paymentId, processInstanceKey
  local status=$(wait_final "$3") details
  details=$(payment "$3" | jq -r '[.payment.rejectReason // "-", (if .payment.cutOff then "да" else "нет" end), (.durationMs // "-" | tostring)] | @tsv')
  printf '%s\t%s\t%s\t%s\t%s\t%s\n' "$1" "$2" "$3" "$4" "$status" "$details" >> "$SUMMARY"
  log "  итог: $status ($(echo "$details" | tr '\t' ' '))"
}

run() { # №, сценарий, тело запроса
  local ids
  ids=$(start_payment "$3")
  log "$1. $2: платёж ${ids% *}, процесс ${ids#* }"
  record "$1" "$2" ${ids}
}

body() { # clientId, сумма, emulate[, manualReviewTimeout]
  jq -nc --arg c "$1" --argjson a "$2" --argjson e "$3" --arg t "${4:-}" \
    '{amount: $a, currency: "RUB", clientId: $c, counterpartyId: ("seller-" + ($c | ltrimstr("client-"))), emulate: $e}
     + (if $t == "" then {} else {manualReviewTimeout: $t} end)'
}

log "ждём стенд"
wait_for "payment-service" curl -sf "$API/health"
wait_for "FraudCheck Service" curl -sf http://localhost:3001/health
wait_for "Notification Service" curl -sf http://localhost:3002/health
wait_for "Bank Integration Service" curl -sf http://localhost:3003/health
wait_for "банк" curl -sf http://localhost:3004/health
wait_for "Zeebe" curl -sf http://localhost:9600/actuator/health/readiness
wait_for "Tasklist" curl -sf -c "$COOKIES/tasklist" -X POST "$TASKLIST/api/login" -d 'username=demo&password=demo'
wait_for "Operate" curl -sf -c "$COOKIES/operate" -X POST "$OPERATE/api/login?username=demo&password=demo"
# deploy-process при первом старте может опередить готовность Zeebe; та же схема повторно новую версию не создаёт.
# Схему возврата постфактум deploy-process из задания не разворачивает — разворачиваем её здесь.
docker compose --progress quiet run --rm -T -v "$HOST_DIR/post-factum-refund.bpmn:/post-factum-refund.bpmn:ro" deploy-process "
  echo '$ zbctl deploy process.bpmn'; zbctl deploy /process.bpmn --host zeebe --port 26500 --insecure;
  echo '$ zbctl deploy post-factum-refund.bpmn'; zbctl deploy /post-factum-refund.bpmn --host zeebe --port 26500 --insecure" > results/deploy.txt
log "схемы payment-process и post-factum-refund развёрнуты (results/deploy.txt)"

printf '№\tсценарий\tpaymentId\tprocessInstanceKey\tстатус\tпричина отказа\tcut-off\tмс до итога\n' > "$SUMMARY"

run 1 "успех: проверки разрешили" "$(body client-01 1500 '{}')"
run 2 "запрет антифрода" "$(body client-02 2500 '{"fraud":"DENY"}')"

ids=$(start_payment "$(body client-03 32000 '{"fraud":"MANUAL"}')")
log "3. ручная проверка, оператор разрешил: платёж ${ids% *}, процесс ${ids#* }"
operator_decides "${ids#* }" ALLOW
record 3 "ручная проверка: разрешено" ${ids}

ids=$(start_payment "$(body client-04 45000 '{"fraud":"MANUAL"}')")
log "4. ручная проверка, оператор запретил: платёж ${ids% *}, процесс ${ids#* }"
REVIEW_PAUSE=0 operator_decides "${ids#* }" DENY
record 4 "ручная проверка: запрет" ${ids}

run 5 "антифрод молчит: cut-off 3 с" "$(body client-05 1200 '{"fraud":"SILENT"}')"

ids=$(start_payment "$(body client-55 51000 '{"fraud":"MANUAL"}' PT10S)")
log "5a. оператор молчит: cut-off ручной проверки: платёж ${ids% *}, процесс ${ids#* }"
record 5a "оператор молчит: cut-off ручной проверки" ${ids}
for _ in $(seq 1 30); do
  task=$(curl -sf -b "$COOKIES/tasklist" -X POST "$TASKLIST/v1/tasks/search" -H 'Content-Type: application/json' \
    -d "{\"state\":\"CANCELED\",\"processInstanceKey\":\"${ids#* }\"}" | jq -r '.[0].id // empty')
  [ -n "$task" ] && break
  sleep 1
done
[ -n "$task" ] || { log "  снятая задача ручной проверки не найдена"; exit 1; }
assign=$(curl -s -o "$COOKIES/discard" -w '%{http_code}' -b "$COOKIES/tasklist" -X PATCH "$TASKLIST/v1/tasks/$task/assign" \
  -H 'Content-Type: application/json' -d '{"assignee":"demo","allowOverrideAssignment":true}')
complete=$(curl -s -o "$COOKIES/late-decision" -w '%{http_code}' -b "$COOKIES/tasklist" -X PATCH "$TASKLIST/v1/tasks/$task/complete" \
  -H 'Content-Type: application/json' -d '{"variables":[{"name":"reviewDecision","value":"\"DENY\""}]}')
transfers=$(payment "${ids% *}" | jq '[.operations[] | select(.step == "TRANSFER_TO_COUNTERPARTY")] | length')
log "5b. оператор решает после срока: назначить — HTTP $assign, завершить — HTTP $complete ($(tr -s ' \n' ' ' < "$COOKIES/late-decision" | head -c 160)); статус $(payment "${ids% *}" | jq -r .payment.status), переводов: $transfers"
case "$complete" in 2*) log "  решение после срока принято"; exit 1 ;; esac
[ "$transfers" = 1 ] || { log "  ожидался один перевод"; exit 1; }
printf '5b\tрешение оператора после срока\t%s\t%s\tHTTP %s, переводов: %s\t-\t-\t-\n' "${ids% *}" "${ids#* }" "$complete" "$transfers" >> "$SUMMARY"

ids=$(start_payment "$(body client-5c 1250 '{"fraud":"LATE_MANUAL"}')")
log "5c. антифрод ответил «ручная проверка» после срока: платёж ${ids% *}, процесс ${ids#* }"
record 5c "«ручная проверка» пришла после срока" ${ids}
late=""
for _ in $(seq 1 30); do
  late=$(docker compose logs --no-color --no-log-prefix notification-service | grep "${ids% *}.*после срока" || true)
  [ -n "$late" ] && break
  sleep 1
done
[ -n "$late" ] || { log "  безопасность не получила уведомление о поздней ручной проверке"; exit 1; }
log "  лог Notification Service: $late"

ids=$(start_payment "$(body client-06 3300 '{"transfer":"LOST"}')")
log "6. ответ о переводе потерян: платёж ${ids% *}, процесс ${ids#* }"
record 6 "ответ о переводе потерян" ${ids}
docker restart bank >/dev/null 2>&1
wait_for "банк" curl -sf http://localhost:3004/health
transfer=$(curl -sf "http://localhost:3004/transfers/${ids% *}%3ATRANSFER_TO_COUNTERPARTY" | jq -r .status)
log "6a. банк перезапущен: статус перевода из сценария 6 — $transfer"
docker compose logs --no-color --no-log-prefix bank | grep "состояние в" | tail -1 | sed 's/^/  лог банка: /' || true
[ "$transfer" = DONE ] || { log "  банк потерял перевод"; exit 1; }
printf '6a\tбанк перезапущен: история операций сохранилась\t%s\t-\tперевод %s\t-\t-\t-\n' "${ids% *}" "$transfer" >> "$SUMMARY"

ids=$(start_payment "$(body client-07 2700 '{"fraud":"DENY","releaseFailures":10}')")
log "7. разморозка не проходит: платёж ${ids% *}, процесс ${ids#* }"
read -r incident job < <(active_incident "${ids#* }")
log "  инцидент $incident в Operate: $OPERATE/processes/${ids#* } (задача $job), устранение через ${INCIDENT_PAUSE} с"
sleep "$INCIDENT_PAUSE"
zbctl update retries "$job" --retries 1 >/dev/null
zbctl resolve incident "$incident" >/dev/null
log "  SRE: банк снова отвечает, попытка возвращена, инцидент снят"
record 7 "разморозка не проходит → инцидент → повтор" ${ids}

run 8a "AML: первый платёж пары, результат в кеше" "$(body client-08 900 '{}')"
run 8b "AML-провайдер молчит, лимиты и GeoRisk ответили" "$(body client-08 950 '{"aml":"SILENT"}')"
run 8c "лимиты и GeoRisk молчат, AML есть в кеше" "$(body client-08 990 '{"aml":"SILENT","limits":"SILENT"}')"
run 8d "AML запретил, лимиты и GeoRisk молчат" "$(body client-08d 970 '{"aml":"DENY","limits":"SILENT"}')"

docker stop redis >/dev/null 2>&1
run 9 "Redis остановлен" "$(body client-09 700 '{}')"
docker start redis >/dev/null 2>&1
wait_for "Redis" docker compose exec -T redis redis-cli ping
sleep 3 # сервис переподключается к Redis сам, без перезапуска

key=$(new_key)
for i in 1 2 3 4 5; do post_payment "$(body client-10 1800 '{}')" "$key" > "$COOKIES/concurrent-$i" & done
wait
answers=$(for i in 1 2 3 4 5; do cut -d' ' -f1 "$COOKIES/concurrent-$i"; done | sort | uniq -c | tr -s ' ' | tr '\n' ';')
payments=$(for i in 1 2 3 4 5; do cut -d' ' -f2- "$COOKIES/concurrent-$i" | jq -r .paymentId; done | sort -u)
[ "$(echo "$payments" | wc -l | tr -d ' ')" = 1 ] || { log "  одновременные запросы получили разные платежи: $payments"; exit 1; }
ids=$(with_process "$payments")
count=$(count_instances payment_instances "${ids% *}")
log "10. пять одновременных запросов с одним ключом: ответы HTTP [$answers], платёж ${ids% *}, экземпляров процесса: $count"
[ "$count" = 1 ] || { log "  ожидался один экземпляр"; exit 1; }
record 10 "пять одновременных запросов с одним ключом" ${ids}

reply=$(post_payment "$(body client-10 9999 '{}')" "$key")
log "11. тот же ключ, другая сумма: HTTP ${reply%% *} ${reply#* }"
conflict=${reply%% *}
# ответ на первый запрос до маркетплейса не дошёл, и он повторяет тот же запрос с тем же ключом
reply=$(post_payment "$(body client-10 1800 '{}')" "$key")
same=$(echo "${reply#* }" | jq -r .paymentId)
holds=$(payment "$same" | jq '[.operations[] | select(.step == "HOLD_FUNDS")] | length')
log "  тот же ключ, та же сумма: HTTP ${reply%% *}, платёж $same, заморозок в журнале: $holds"
[ "${reply%% *}" = 202 ] && [ "$same" = "$payments" ] && [ "$holds" = 1 ] || { log "  повтор создал второй платёж или заморозку"; exit 1; }
printf '11\tтот же ключ: другая сумма, затем та же\t%s\t-\tHTTP %s, затем HTTP %s, заморозок: %s\t-\t-\t-\n' "$same" "$conflict" "${reply%% *}" "$holds" >> "$SUMMARY"

# --- отказы Camunda и банка

docker stop zeebe >/dev/null 2>&1
key=$(new_key)
reply=$(post_payment "$(body client-12 1300 '{}')" "$key")
log "12. Camunda недоступна при приёме платежа: HTTP ${reply%% *} ${reply#* }"
[ "${reply%% *}" = 503 ] || { log "  ожидался ответ 503"; exit 1; }
pending=$(echo "${reply#* }" | jq -r .paymentId)
docker start zeebe >/dev/null 2>&1
wait_for "Zeebe" curl -sf http://localhost:9600/actuator/health/readiness
for attempt in $(seq 1 20); do
  reply=$(post_payment "$(body client-12 1300 '{}')" "$key")
  [ "${reply%% *}" = 202 ] && break
  sleep 3
done
ids=$(with_process "$(echo "${reply#* }" | jq -r .paymentId)")
log "  Zeebe снова доступен, повтор с тем же ключом (попытка $attempt): платёж ${ids% *}, процесс ${ids#* }"
[ "${ids% *}" = "$pending" ] || { log "  повтор получил другой платёж"; exit 1; }
record 12 "Camunda недоступна: 503, повтор с тем же ключом" ${ids}

key=$(new_key)
reply=$(post_payment "$(body client-12a 1350 '{"start":"LOST"}')" "$key")
log "12a. Zeebe принял сообщение о старте, ответ потерян: HTTP ${reply%% *} ${reply#* }"
[ "${reply%% *}" = 503 ] || { log "  ожидался ответ 503"; exit 1; }
lost=$(echo "${reply#* }" | jq -r .paymentId)
reply=$(post_payment "$(body client-12a 1350 '{}')" "$key")
[ "${reply%% *}" = 202 ] || { log "  повтор: HTTP ${reply}"; exit 1; }
ids=$(with_process "$(echo "${reply#* }" | jq -r .paymentId)")
[ "${ids% *}" = "$lost" ] || { log "  повтор получил другой платёж"; exit 1; }
count=$(count_instances payment_instances "$lost")
log "  повтор с тем же ключом: HTTP 202, тот же платёж, экземпляров процесса: $count"
[ "$count" = 1 ] || { log "  ожидался один экземпляр"; exit 1; }
record 12a "ответ Zeebe о старте потерян, повтор с тем же ключом" ${ids}

docker stop zeebe >/dev/null 2>&1
docker restart payment-service >/dev/null 2>&1
wait_for "payment-service" curl -s -o "$COOKIES/discard" "$API/health" # отвечает, но схемы ещё не развёрнуты
key=$(new_key)
reply=$(post_payment "$(body client-12b 1250 '{}')" "$key")
log "12b. Payment Service перезапущен, Camunda недоступна: HTTP ${reply%% *} ${reply#* }"
[ "${reply%% *}" = 503 ] || { log "  ожидался ответ 503"; exit 1; }
pending=$(echo "${reply#* }" | jq -r .paymentId)
[ -n "$pending" ] && [ "$pending" != null ] || { log "  в ответе 503 нет paymentId"; exit 1; }
docker start zeebe >/dev/null 2>&1
wait_for "Zeebe" curl -sf http://localhost:9600/actuator/health/readiness
wait_for "payment-service" curl -sf "$API/health"
deployed=$(docker compose logs --no-color --no-log-prefix payment-service | grep "схемы развёрнуты" | tail -1)
log "  лог после перезапуска: $deployed"
case "$deployed" in *"payment-process v1"*"post-factum-refund v1"*|*"post-factum-refund v1"*"payment-process v1"*) ;;
  *) log "  после перезапуска ожидалась версия 1 обеих схем"; exit 1 ;; esac
reply=$(post_payment "$(body client-12b 1250 '{}')" "$key")
[ "${reply%% *}" = 202 ] || { log "  повтор: HTTP ${reply}"; exit 1; }
ids=$(with_process "$(echo "${reply#* }" | jq -r .paymentId)")
log "  Camunda доступна, схемы развёрнуты, повтор с тем же ключом: платёж ${ids% *}, процесс ${ids#* }"
[ "${ids% *}" = "$pending" ] || { log "  повтор получил другой платёж"; exit 1; }
record 12b "сервис перезапущен без Camunda: 503, повтор с тем же ключом" ${ids}
# после перезапуска Zeebe Operate догоняет импорт не сразу, а сценарий 14 ищет задачу через Operate
count_instances payment_instances "${ids% *}" >/dev/null

ids=$(start_payment "$(body client-13 1400 '{"hold":"LATE"}')")
log "13. запрос заморозки задержался в сети: платёж ${ids% *}, процесс ${ids#* }"
record 13 "запрос заморозки задержался в сети" ${ids}
sleep 2
docker compose logs --no-color --no-log-prefix bank | grep "${ids% *}.*после отмены" | sed 's/^/  лог банка: /' || true

ids=$(start_payment "$(body client-13a 1450 '{"hold":"LOST"}')")
log "13a. банк заморозил сумму, ответ потерян: платёж ${ids% *}, процесс ${ids#* }"
record 13a "ответ о заморозке потерян" ${ids}
docker compose logs --no-color --no-log-prefix bank | grep "${ids% *} банк: заморозка" | sed 's/^/  лог банка: /' || true

ids=$(start_payment "$(jq -c '. + {transferExecutionWindow: "PT25S", clockSkewMargin: "PT5S"}' <<<"$(body client-14 2100 '{"transfer":"NOT_RECEIVED"}')")")
log "14. защита разморозки (окно 25 с + запас 5 с): платёж ${ids% *}, процесс ${ids#* }"
wait_payment "${ids% *}" '.payment.status == "TRANSFER_STATUS_UNKNOWN"' || exit 1
element=$(active_element "${ids#* }" Task_CheckTransferStatus) || { log "  Operate не показал задачу «Уточнить статус перевода»"; exit 1; }
log "  перевод ушёл в банк, итог неизвестен; переводим экземпляр в путь отказа (задача $element)"
dotnet run tools/move-to-reject.cs -- "${ids#* }" "$element" | sed 's/^/  /'
record 14 "защита разморозки: перевод мог пройти" ${ids}
docker compose logs --no-color --no-log-prefix payment-service | grep "${ids% *} RELEASE_FUNDS" | sed 's/^/  лог: /' || true

ids=$(start_payment "$(body client-15 99000 '{"hold":"DECLINE"}')")
log "15. не хватает денег: платёж ${ids% *}, процесс ${ids#* }"
record 15 "не хватает денег" ${ids}

run 16 "банк отклонил перевод" "$(body client-16 2600 '{"transfer":"DECLINE"}')"

ids=$(start_payment "$(jq -c '. + {transferExecutionWindow: "PT2S", clockSkewMargin: "PT2S"}' <<<"$(body client-17 2700 '{"transfer":"NOT_RECEIVED"}')")")
log "17. перевод не дошёл до банка (окно 2 с + запас 2 с): платёж ${ids% *}, процесс ${ids#* }"
record 17 "перевод не найден после окна и запаса" ${ids}

ids=$(start_payment "$(body client-18 41000 '{"fraud":"MANUAL","limits":"DENY","externalDelay":"PT2S"}')")
log "18. запрет внешних проверок при открытой ручной проверке: платёж ${ids% *}, процесс ${ids#* }"
record 18 "запрет внешних проверок снимает ручную проверку" ${ids}
for _ in $(seq 1 30); do
  task=$(curl -sf -b "$COOKIES/tasklist" -X POST "$TASKLIST/v1/tasks/search" -H 'Content-Type: application/json' \
    -d "{\"state\":\"CANCELED\",\"processInstanceKey\":\"${ids#* }\"}" | jq -r '.[0] | select(.) | "\(.name): \(.taskState)"')
  [ -n "$task" ] && break
  sleep 1
done
log "  Tasklist: ${task:-задача не найдена}"

ids=$(start_payment "$(body client-19 1900 '{"fraud":"MANUAL","aml":"DENY","externalDelay":"PT5S"}')")
log "19. запрет внешней проверки пришёл после срока, пока идёт ручная проверка: платёж ${ids% *}, процесс ${ids#* }"
operator_decides "${ids#* }" ALLOW
record 19 "поздний запрет после cut-off найден перед переводом" ${ids}
run 20 "уведомление не прошло дважды" "$(body client-20 800 '{"notifyFailures":2}')"

docker stop fraud-check-service >/dev/null 2>&1
run 21 "FraudCheck Service остановлен: проверки по cut-off" "$(body client-21 1100 '{}')"
docker start fraud-check-service >/dev/null 2>&1
wait_for "FraudCheck Service" curl -sf http://localhost:3001/health

# --- возврат постфактум

ids=$(start_payment "$(body client-21a 1150 '{"aml":"DENY","externalDelay":"PT8S"}')")
id=${ids% *}
log "21a. FraudCheck Service упал посреди проверки: платёж $id, процесс ${ids#* }; AML-провайдер ответит через 8 с"
wait_payment "$id" '.payment.status == "COMPLETED"' || exit 1
docker kill fraud-check-service >/dev/null 2>&1
log "  платёж проведён по cut-off; FraudCheck Service убит (SIGKILL), пока ждал провайдера, и запущен снова"
docker start fraud-check-service >/dev/null 2>&1
record_refund 21a "FraudCheck Service упал посреди проверки → проверка после перезапуска → возврат" "$id"
docker compose logs --no-color --no-log-prefix fraud-check-service | grep "$id" | sed 's/^/  лог FraudCheck: /' || true

id=$(completed_payment client-r1 1500)
log "R1. возврат: платёж $id проведён, сигнал о мошенничестве → HTTP $(fraud_detected "$id")"
record_refund R1 "возврат, сумма удержана с продавца" "$id"

id=$(completed_payment client-r2 1600)
log "R2. ответ о возврате потерян: платёж $id → HTTP $(fraud_detected "$id" '{"refund":"LOST"}')"
record_refund R2 "ответ о возврате потерян" "$id"
log "  возвратов в журнале: $(payment "$id" | jq '[.operations[] | select(.step == "REFUND_TO_CLIENT")] | length')"

id=$(completed_payment client-r3 1700)
log "R3. банк отклонил возврат: платёж $id → HTTP $(fraud_detected "$id" '{"refund":"DECLINE"}')"
wait_payment "$id" '.refund.status == "REFUND_DETAILS_REQUESTED"' || exit 1
first=$(wait_refund_instance "$id")
log "  клиента попросили указать новые реквизиты, процесс возврата $first ждёт"
log "R5. повторный сигнал о мошенничестве, пока возврат ждёт: HTTP $(fraud_detected "$id")"
sleep 5
count=$(refund_instances "$id" | wc -l | tr -d ' ')
log "  экземпляров возврата по платежу: $count"
printf 'R5\tповторный сигнал, пока возврат идёт\t%s\t%s\tэкземпляров возврата: %s\t-\t-\t-\n' "$id" "$first" "$count" >> "$SUMMARY"
log "  клиент указал реквизиты: $(curl -s -X POST "$API/payments/$id/refund-details")"
record_refund R3 "банк отклонил возврат, новые реквизиты" "$id"

id=$(completed_payment client-r6 1550)
for i in 1 2 3; do fraud_detected "$id" > "$COOKIES/signal-$i" & done
wait
log "R6. три одновременных сигнала о мошенничестве по платежу $id: HTTP $(cat "$COOKIES"/signal-* | tr '\n' ' ')"
wait_payment "$id" '.refund.status == "REFUNDED"' || exit 1
count=$(count_instances refund_instances "$id")
refunds=$(payment "$id" | jq '[.operations[] | select(.step == "REFUND_TO_CLIENT")] | length')
log "  экземпляров возврата: $count, возвратов в журнале: $refunds"
[ "$count" = 1 ] && [ "$refunds" = 1 ] || { log "  ожидался один возврат"; exit 1; }
printf 'R6\tтри одновременных сигнала о мошенничестве\t%s\t%s\tэкземпляров возврата: %s, возвратов: %s\t-\t-\t-\n' "$id" "$(refund_instances "$id")" "$count" "$refunds" >> "$SUMMARY"

id=$(completed_payment client-r4 1500)
log "R4. на балансе продавца не хватает: платёж $id → HTTP $(fraud_detected "$id" '{"sellerBalance":500}')"
record_refund R4 "на балансе продавца не хватило" "$id"

docker stop bank-integration-service >/dev/null 2>&1
ids=$(start_payment "$(body client-22 2200 '{}')")
log "22. сервис интеграции с банком остановлен: платёж ${ids% *}, процесс ${ids#* }; команда заморозки ждёт в Kafka"
sleep 12 # дольше срока ожидания результата: шаг считает ответ потерянным и отправляет отмену заморозки
docker start bank-integration-service >/dev/null 2>&1
record 22 "сервис интеграции с банком остановлен" ${ids}
docker compose logs --no-color --no-log-prefix payment-service | grep "${ids% *} HOLD_FUNDS" | sed 's/^/  лог: /' || true

ids=$(start_payment "$(body client-22a 2300 '{"fraud":"MANUAL"}')")
log "22a. сервис интеграции с банком остановлен на шаге перевода: платёж ${ids% *}, процесс ${ids#* }"
review_task "${ids#* }" >/dev/null # платёж ждёт оператора: шлюз останавливаем до команды перевода
docker stop bank-integration-service >/dev/null 2>&1
REVIEW_PAUSE=0 operator_decides "${ids#* }" ALLOW
log "  команда перевода ждёт в Kafka; шлюз запустится через 12 с"
correlation=""
for _ in $(seq 1 10); do
  correlation=$(docker compose exec -T postgres psql -U payments -d payments -tAc \
    "select correlation_id from pending_bank_command where payment_id = '${ids% *}' and operation = 'TRANSFER'" | tr -d '\r')
  [ -n "$correlation" ] && break
  sleep 0.5
done
[ -n "$correlation" ] || { log "  команда перевода не найдена среди незавершённых"; exit 1; }
# результат с идентификатором этой команды, но о другой операции: задачу перевода он завершить не должен
kafka_send bank__v1__operation-result "${ids% *}" "{\"correlationId\":\"$correlation\",\"operation\":\"HOLD\",\"paymentId\":\"${ids% *}\",\"idempotencyKey\":\"${ids% *}:HOLD_FUNDS\",\"status\":\"FULFILLED\",\"askedAt\":\"2026-11-30T00:00:00Z\"}"
sleep 11 # дольше срока ожидания результата: задача перевода выдана заново, шаг видит, что перевод уходил
docker start bank-integration-service >/dev/null 2>&1
record 22a "сервис интеграции с банком остановлен на шаге перевода" ${ids}
transfers=$(payment "${ids% *}" | jq '[.operations[] | select(.step == "TRANSFER_TO_COUNTERPARTY")] | length')
docker compose logs --no-color --no-log-prefix payment-service | grep -E "${ids% *} (TRANSFER_TO_COUNTERPARTY|CHECK_TRANSFER_STATUS|результат)" | sed 's/^/  лог: /' || true
docker compose logs --no-color --no-log-prefix bank | grep "${ids% *} банк: перевод" | sed 's/^/  лог банка: /' || true
[ "$transfers" = 1 ] || { log "  ожидался один перевод в журнале"; exit 1; }
dead=$(kafka_read bank__v1__operation-result__dlq "$correlation")
log "  bank__v1__operation-result__dlq: $(echo "$dead" | head -c 300)"
[ "$(echo "$dead" | grep -c .)" = 1 ] || { log "  чужой результат команды перевода не отложен в топик недоставленных"; exit 1; }

broken=broken-$(new_key)
kafka_send fraud-check__v1__command "$broken:json" '{"type":"REQUEST_FRAUD_CHECK","paymentId":'
kafka_send bank__v1__command "$broken:fields" '{"operation":"TRANSFER","paymentId":"x"}'
kafka_send bank__v1__operation-result "$broken:json" 'not json'
kafka_send bank__v1__operation-result "$broken:payment" \
  '{"correlationId":"none","operation":"TRANSFER","paymentId":"no-such-payment","idempotencyKey":"no-such-payment:TRANSFER_TO_COUNTERPARTY","status":"FULFILLED","askedAt":"2026-11-30T00:00:00Z"}'
ids=$(start_payment "$(body client-23 1050 '{}')")
log "23. битые сообщения в fraud-check__v1__command, bank__v1__command и bank__v1__operation-result, следом платёж ${ids% *}, процесс ${ids#* }"
record 23 "битые сообщения отложены в топики недоставленных" ${ids}
for target in fraud-check__v1__command:json bank__v1__command:fields bank__v1__operation-result:json bank__v1__operation-result:payment; do
  dead=$(kafka_read "${target%%:*}__dlq" "$broken:${target#*:}")
  log "  ${target%%:*}__dlq: $(echo "$dead" | head -c 300)"
  [ "$(echo "$dead" | grep -c .)" = 1 ] || { log "  ожидалось одно сообщение $broken:${target#*:} в ${target%%:*}__dlq"; exit 1; }
done

ids=$(start_payment "$(body client-r8 1750 '{"fraud":"LATE_DENY"}')")
id=${ids% *}
log "R8. запрет антифрода пришёл после перевода: платёж $id проведён по cut-off, возврат запускается сам"
record_refund R8 "запрет антифрода после перевода → возврат без сигнала" "$id"

id=$(completed_payment client-r7 1650)
log "R7. банк не исполняет возврат (окно 2 с + запас 2 с): платёж $id → HTTP $(fraud_detected "$id" '{"refundNotReceived":3}' PT2S PT2S)"
refund=$(wait_refund_instance "$id")
read -r incident job < <(active_incident "$refund")
log "  три отправки возврата банк не исполнил: инцидент $incident в Operate: $OPERATE/processes/$refund (задача $job), устранение через ${INCIDENT_PAUSE} с"
sleep "$INCIDENT_PAUSE"
zbctl update retries "$job" --retries 1 >/dev/null
zbctl resolve incident "$incident" >/dev/null
log "  SRE: банк снова принимает возвраты, попытка возвращена, инцидент снят"
record_refund R7 "банк трижды не исполнил возврат → инцидент → повтор" "$id"

# --- отказы сервисов и опоздания ответов из задания 5

pending_command() { # paymentId, операция банка -> correlationId незавершённой команды
  local found
  for _ in $(seq 1 20); do
    found=$(docker compose exec -T postgres psql -U payments -d payments -tAc \
      "select correlation_id from pending_bank_command where payment_id = '$1' and operation = '$2'" | tr -d '\r')
    [ -n "$found" ] && { echo "$found"; return 0; }
    sleep 0.5
  done
  return 1
}

service_log() { docker compose logs --no-color --no-log-prefix "$1"; }

docker pause fraud-check-service >/dev/null
ids=$(start_payment "$(body client-24 1120 '{}')")
sleep 1
docker unpause fraud-check-service >/dev/null
log "24. FraudCheck Service был недоступен 1 с: платёж ${ids% *}, процесс ${ids#* }; команды проверок ждали в Kafka"
record 24 "FraudCheck Service недоступен 1 с" ${ids}
service_log fraud-check-service | grep "${ids% *}" | sed 's/^/  лог FraudCheck: /' || true

ids=$(start_payment "$(body client-25 1130 '{"fraud":"DENY","fraudDelay":"PT3.2S"}')")
log "25. запрет антифрода пришёл через 0,2 с после срока: платёж ${ids% *}, процесс ${ids#* }"
record 25 "запрет антифрода через 0,2 с после срока" ${ids}
service_log payment-service | grep -E "${ids% *} (ответ антифрода|RECHECK_DECISIONS)" | sed 's/^/  лог: /' || true

ids=$(start_payment "$(body client-26 1140 '{"aml":"DENY","fraud":"MANUAL","fraudDelay":"PT1S"}')")
log "26. внешняя проверка запретила сразу, антифрод ответил «ручная проверка» через 1 с: платёж ${ids% *}, процесс ${ids#* }"
record 26 "«ручная проверка» после отказа" ${ids}
sleep 2 # ответ антифрода к этому моменту точно обработан
late=$(service_log payment-service | grep -c "${ids% *} ответ антифрода: MANUAL" || true)
status=$(payment "${ids% *}" | jq -r .payment.status)
tasks=$(curl -sf -b "$COOKIES/tasklist" -X POST "$TASKLIST/v1/tasks/search" -H 'Content-Type: application/json' \
  -d "{\"processInstanceKey\":\"${ids#* }\"}" | jq length)
log "  «ручная проверка» получена: $late, статус после неё: $status, задач оператора: $tasks"
[ "$late" = 1 ] && [ "$status" = REJECTED ] && [ "$tasks" = 0 ] || { log "  поздняя «ручная проверка» изменила платёж"; exit 1; }

ids=$(start_payment "$(body client-27 1160 '{"fraudDuplicates":1}')")
log "27. антифрод опубликовал ответ дважды: платёж ${ids% *}, процесс ${ids#* }"
record 27 "ответ проверки пришёл дважды" ${ids}
answers=$(service_log payment-service | grep -c "${ids% *} ответ антифрода: ALLOW" || true)
repeats=$(service_log payment-service | grep -c "${ids% *} fraud-check-result: повтор ответа" || true)
log "  ответов антифрода прочитано из Kafka: $answers, повтор Zeebe отклонил: $repeats"
[ "$answers" = 2 ] && [ "$repeats" = 1 ] || { log "  повтор ответа дошёл до процесса"; exit 1; }

ids=$(start_payment "$(body client-28 1170 '{"fraud":"DENY","fraudDelay":"PT6S"}')")
id=${ids% *}
wait_payment "$id" '.payment.status == "CHECKING"' || exit 1
docker stop payment-service >/dev/null 2>&1
log "28. Payment Service остановлен во время проверок: платёж $id, процесс ${ids#* }; срок проверок истечёт без сервиса, запрет антифрода ляжет в Kafka через 6 с"
sleep 8
docker start payment-service >/dev/null 2>&1
wait_for "payment-service" curl -sf "$API/health"
record 28 "запрет лежал в Kafka, пока сервис был остановлен" ${ids}
service_log payment-service | grep -E "дочитал fraud-check|$id (ответ антифрода|RECHECK_DECISIONS)" | tail -3 | sed 's/^/  лог: /' || true

docker pause bank-integration-service >/dev/null 2>&1
ids=$(start_payment "$(body client-29 1180 '{}')")
id=${ids% *}
pending_command "$id" HOLD >/dev/null || { log "  команда заморозки не найдена"; exit 1; }
docker pause payment-service >/dev/null 2>&1
docker unpause bank-integration-service >/dev/null 2>&1
log "29. обработчики Payment Service остановлены до начала проверок: платёж $id, процесс ${ids#* }; результат заморозки ждёт в Kafka 4 с"
sleep 4
docker unpause payment-service >/dev/null 2>&1
record 29 "обработчики остановлены дольше 3 с до проверок" ${ids}
service_log payment-service | grep -E "$id (HOLD_FUNDS|REQUEST_FRAUD_CHECK|REQUEST_EXTERNAL_CHECK)" | sed 's/^/  лог: /' || true

ids=$(start_payment "$(jq -c '. + {transferExecutionWindow: "PT3S", clockSkewMargin: "PT2S"}' <<<"$(body client-30 2400 '{"fraud":"MANUAL"}')")")
id=${ids% *}
log "30. команда перевода пролежала в Kafka дольше срока исполнения (3 с): платёж $id, процесс ${ids#* }"
review_task "${ids#* }" >/dev/null # платёж ждёт оператора: шлюз останавливаем до команды перевода
docker stop bank-integration-service >/dev/null 2>&1
REVIEW_PAUSE=0 operator_decides "${ids#* }" ALLOW
pending_command "$id" TRANSFER >/dev/null || { log "  команда перевода не найдена"; exit 1; }
sleep 5 # дольше срока исполнения перевода
docker start bank-integration-service >/dev/null 2>&1
record 30 "команда перевода пролежала в Kafka дольше срока исполнения" ${ids}
transfer=$(curl -sf "http://localhost:3004/transfers/${id}%3ATRANSFER_TO_COUNTERPARTY" | jq -r .status)
service_log bank-integration-service | grep "$id TRANSFER" | sed 's/^/  лог шлюза: /' || true
log "  перевод в банке: $transfer"
[ "$transfer" = NOT_FOUND ] || { log "  просроченный перевод дошёл до банка"; exit 1; }

ids=$(start_payment "$(jq -c '. + {transferExecutionWindow: "PT3S", clockSkewMargin: "PT2S"}' <<<"$(body client-30a 2420 '{"transfer":"SLOW_ANSWER"}')")")
id=${ids% *}
log "30a. банк выполнил перевод, шлюз упал до публикации результата, повтор команды — после срока исполнения (3 с): платёж $id, процесс ${ids#* }"
transfer=
for _ in $(seq 1 100); do # банк провёл перевод и держит ответ 4 с — шлюз всё это время ждёт ответа
  transfer=$(curl -sf "http://localhost:3004/transfers/${id}%3ATRANSFER_TO_COUNTERPARTY" | jq -r .status)
  [ "$transfer" = DONE ] && break
  sleep 0.1
done
[ "$transfer" = DONE ] || { log "  банк не провёл перевод"; exit 1; }
docker kill bank-integration-service >/dev/null 2>&1
log "  банк провёл перевод; шлюз убит (SIGKILL), пока ждал ответа банка: результат не опубликован, команда в Kafka не подтверждена"
sleep 5 # дольше срока исполнения перевода
docker start bank-integration-service >/dev/null 2>&1
record 30a "повтор выполненного перевода после срока: шлюз упал до публикации результата" ${ids}
status=$(payment "$id" | jq -r .payment.status)
journal=$(payment "$id" | jq -r '[.operations[] | "\(.step):\(.result)"] | join(", ")')
releases=$(payment "$id" | jq '[.operations[] | select(.step == "RELEASE_FUNDS")] | length')
transfer=$(curl -sf "http://localhost:3004/transfers/${id}%3ATRANSFER_TO_COUNTERPARTY" | jq -r .status)
executed=$(service_log bank | grep -c "$id банк: перевод .* — DONE" || true)
repeat=$(service_log bank-integration-service | grep "$id TRANSFER " | grep -c "банк уже провёл операцию по этому ключу" || true)
service_log bank-integration-service | grep "$id TRANSFER" | sed 's/^/  лог шлюза: /' || true
service_log bank | grep "$id банк: перевод" | sed 's/^/  лог банка: /' || true
service_log payment-service | grep -E "$id (TRANSFER_TO_COUNTERPARTY|CHECK_TRANSFER_STATUS|результат)" | sed 's/^/  лог: /' || true
log "  статус $status, журнал: $journal; перевод в банке: $transfer, проведён раз: $executed; повтор получил итог банка: $repeat"
[ "$status" = COMPLETED ] && [ "$releases" = 0 ] && [ "$transfer" = DONE ] && [ "$executed" = 1 ] && [ "$repeat" -ge 1 ] \
  || { log "  повтор выполненного перевода не восстановил итог банка"; exit 1; }

ids=$(start_payment "$(body client-31 2450 '{"fraud":"MANUAL"}')")
id=${ids% *}
log "31. Payment Service упал после отправки команды перевода: платёж $id, процесс ${ids#* }"
review_task "${ids#* }" >/dev/null
docker stop bank-integration-service >/dev/null 2>&1
REVIEW_PAUSE=0 operator_decides "${ids#* }" ALLOW
pending_command "$id" TRANSFER >/dev/null || { log "  команда перевода не найдена"; exit 1; }
docker kill payment-service >/dev/null 2>&1
log "  команда перевода ждёт в Kafka, Payment Service убит (SIGKILL) до результата и запустится через 11 с — позже срока ожидания результата"
sleep 11
docker start payment-service >/dev/null 2>&1
wait_for "payment-service" curl -sf "$API/health"
wait_payment "$id" '.payment.status == "TRANSFER_STATUS_UNKNOWN"' || exit 1
docker start bank-integration-service >/dev/null 2>&1
record 31 "повторная задача после падения Payment Service" ${ids}
transfers=$(payment "$id" | jq '[.operations[] | select(.step == "TRANSFER_TO_COUNTERPARTY")] | length')
service_log payment-service | grep -E "$id (TRANSFER_TO_COUNTERPARTY|CHECK_TRANSFER_STATUS)" | sed 's/^/  лог: /' || true
service_log bank | grep "$id банк: перевод" | sed 's/^/  лог банка: /' || true
[ "$transfers" = 1 ] || { log "  ожидался один перевод в журнале"; exit 1; }

ids=$(start_payment "$(jq -c '. + {transferExecutionWindow: "PT25S", clockSkewMargin: "PT5S"}' <<<"$(body client-32 2500 '{"transfer":"NOT_RECEIVED"}')")")
id=${ids% *}
log "32. разморозка после выполненного перевода: платёж $id, процесс ${ids#* }"
wait_payment "$id" '.payment.status == "TRANSFER_STATUS_UNKNOWN"' || exit 1
element=$(active_element "${ids#* }" Task_CheckTransferStatus) || { log "  Operate не показал задачу «Уточнить статус перевода»"; exit 1; }
log "  запрос перевода до банка не дошёл, итог неизвестен; переводим экземпляр в путь отказа (задача $element)"
dotnet run tools/move-to-reject.cs -- "${ids#* }" "$element" | sed 's/^/  /'
deadline=$(payment "$id" | jq -r .payment.transferDeadline)
code=$(curl -s -o "$COOKIES/late-transfer" -w '%{http_code}' -X POST http://localhost:3004/transfers -H 'Content-Type: application/json' \
  -d "{\"key\":\"$id:TRANSFER_TO_COUNTERPARTY\",\"paymentId\":\"$id\",\"counterpartyId\":\"seller-32\",\"executeBefore\":\"$deadline\"}")
log "  тот же запрос перевода задержался в сети и дошёл до банка уже после этого: HTTP $code $(cat "$COOKIES/late-transfer")"
read -r incident job < <(active_incident "${ids#* }")
message=$(operate /v1/incidents/search "{\"filter\":{\"key\":$incident}}" | jq -r '.items[0].message')
transfer=$(curl -sf "http://localhost:3004/transfers/${id}%3ATRANSFER_TO_COUNTERPARTY" | jq -r .status)
releases=$(payment "$id" | jq '[.operations[] | select(.step == "RELEASE_FUNDS")] | length')
status=$(payment "$id" | jq -r .payment.status)
log "  инцидент $incident в Operate: $message"
log "  перевод в банке: $transfer, разморозок в журнале: $releases, статус платежа: $status"
[ "$transfer" = DONE ] && [ "$releases" = 0 ] && [ "$status" = COMPLETED ] || { log "  разморозка после перевода не остановлена"; exit 1; }
zbctl cancel instance "${ids#* }" >/dev/null
log "  дежурный сверил с банком: деньги у продавца, платёж проведён — экземпляр закрыт"
printf '32\tразморозка после выполненного перевода\t%s\t%s\tинцидент, разморозок: %s, %s\t-\t-\t-\n' "$id" "${ids#* }" "$releases" "$status" >> "$SUMMARY"

run 33 "внешняя проверка запретила, антифрод разрешил" "$(body client-33 1190 '{"aml":"DENY"}')"

log "готово: $SUMMARY"
if command -v column >/dev/null; then column -t -s $'\t' "$SUMMARY"; else cat "$SUMMARY"; fi
