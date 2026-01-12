#!/usr/bin/env bash
set -euo pipefail

usage() {
  cat <<'USAGE'
Usage: requeue-unconsumed.sh <broker> <topic> [group]

Dumps unconsumed messages (based on committed offsets for a consumer group),
resets that group to latest, then republishes the dumped messages.

Required:
  broker   Kafka bootstrap server (e.g. localhost:9092)
  topic    Kafka topic name

Optional:
  group    Consumer group id (or set KAFKA_GROUP)

Notes:
- Messages are treated as newline-delimited text. Keys/headers are not preserved.
- The group should be inactive; offset reset may fail if consumers are running.
USAGE
}

if [[ $# -lt 2 || $# -gt 3 ]]; then
  usage >&2
  exit 1
fi

broker=$1
topic=$2
group=${3:-${KAFKA_GROUP:-}}

if [[ -z "${group}" ]]; then
  echo "Error: consumer group not provided. Pass it as arg 3 or set KAFKA_GROUP." >&2
  usage >&2
  exit 1
fi

find_cmd() {
  local base=$1
  if command -v "${base}" >/dev/null 2>&1; then
    echo "${base}"
    return 0
  fi
  if command -v "${base}.sh" >/dev/null 2>&1; then
    echo "${base}.sh"
    return 0
  fi
  return 1
}

consumer_groups_cmd=$(find_cmd kafka-consumer-groups) || {
  echo "Error: kafka-consumer-groups(.sh) not found in PATH." >&2
  exit 1
}
console_consumer_cmd=$(find_cmd kafka-console-consumer) || {
  echo "Error: kafka-console-consumer(.sh) not found in PATH." >&2
  exit 1
}
console_producer_cmd=$(find_cmd kafka-console-producer) || {
  echo "Error: kafka-console-producer(.sh) not found in PATH." >&2
  exit 1
}

safe_topic=${topic//[^A-Za-z0-9._-]/_}
tmp_file=$(mktemp "/tmp/${safe_topic}.unconsumed.XXXXXX")

cleanup() {
  rm -f "${tmp_file}"
}
trap cleanup EXIT

describe_output=$(
  "${consumer_groups_cmd}" --bootstrap-server "${broker}" \
    --describe --group "${group}" --topic "${topic}"
)

if echo "${describe_output}" | grep -q '^Error:'; then
  echo "Error describing consumer group ${group}." >&2
  echo "${describe_output}" >&2
  exit 1
fi

if ! echo "${describe_output}" | awk -v t="${topic}" 'NR>1 && $2==t {found=1} END {exit found?0:1}'; then
  echo "Error: no offsets found for group ${group} and topic ${topic}." >&2
  exit 1
fi

total_messages=0

while read -r partition current_offset log_end_offset; do
  if [[ "${current_offset}" == "-" || "${log_end_offset}" == "-" ]]; then
    echo "Error: missing offsets for partition ${partition} (group has no commits?)." >&2
    exit 1
  fi
  if ! [[ "${current_offset}" =~ ^[0-9]+$ && "${log_end_offset}" =~ ^[0-9]+$ ]]; then
    echo "Error: unexpected offset values for partition ${partition}." >&2
    exit 1
  fi
  if (( log_end_offset < current_offset )); then
    echo "Error: log end offset is behind current offset for partition ${partition}." >&2
    exit 1
  fi

  message_count=$((log_end_offset - current_offset))
  if (( message_count > 0 )); then
    echo "Dumping ${message_count} messages from partition ${partition}..." >&2
    "${console_consumer_cmd}" --bootstrap-server "${broker}" \
      --topic "${topic}" \
      --partition "${partition}" \
      --offset "${current_offset}" \
      --max-messages "${message_count}" \
      >> "${tmp_file}"
    total_messages=$((total_messages + message_count))
  fi
done < <(
  echo "${describe_output}" | awk -v t="${topic}" 'NR>1 && $2==t {print $3, $4, $5}'
)

echo "Resetting offsets for group ${group} on topic ${topic} to latest..." >&2
"${consumer_groups_cmd}" --bootstrap-server "${broker}" \
  --group "${group}" --topic "${topic}" \
  --reset-offsets --to-latest --execute >&2

if [[ -s "${tmp_file}" ]]; then
  echo "Republishing ${total_messages} messages to ${topic}..." >&2
  "${console_producer_cmd}" --bootstrap-server "${broker}" --topic "${topic}" < "${tmp_file}"
else
  echo "No unconsumed messages to republish." >&2
fi

exit 0
