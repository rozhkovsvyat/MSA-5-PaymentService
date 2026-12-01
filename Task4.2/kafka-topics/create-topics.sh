#!/usr/bin/env bash
# Создаёт топики по декларациям: имя файла *.properties — имя топика, внутри партиции, реплики и настройки топика.
# Уже созданному топику настройки приводятся к декларации. Сервисы топики не создают, у брокера это выключено.
set -euo pipefail
BOOTSTRAP=${BOOTSTRAP:-kafka:9092}

for file in "$(dirname "$0")"/*.properties; do
  topic=$(basename "$file" .properties)
  settings=$(grep -v '^#' "$file" | grep '=')
  partitions=$(sed -n 's/^partitions=//p' <<<"$settings")
  replicas=$(sed -n 's/^replication.factor=//p' <<<"$settings")
  configs=$(grep -v -e '^partitions=' -e '^replication.factor=' <<<"$settings" | paste -sd, -)
  kafka-topics --bootstrap-server "$BOOTSTRAP" --create --if-not-exists --topic "$topic" \
    --partitions "$partitions" --replication-factor "$replicas"
  kafka-configs --bootstrap-server "$BOOTSTRAP" --alter --entity-type topics --entity-name "$topic" --add-config "$configs" >/dev/null
  echo "$topic: partitions=$partitions, replication.factor=$replicas, $configs"
done
