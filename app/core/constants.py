"""Nomes de headers AMQP e chaves de payload usados pelo fluxo de retry/DLX."""

# Header nativo que o RabbitMQ grava quando uma mensagem e dead-lettered.
X_DEATH_HEADER = "x-death"

# Argumentos de declaracao de fila (AMQP e extensoes do RabbitMQ).
# Sao nomes do protocolo, nao configuracao: os VALORES vem sempre de Settings.
X_QUEUE_TYPE_ARG = "x-queue-type"
X_DEAD_LETTER_EXCHANGE_ARG = "x-dead-letter-exchange"
X_DEAD_LETTER_ROUTING_KEY_ARG = "x-dead-letter-routing-key"
X_MESSAGE_TTL_ARG = "x-message-ttl"
QUEUE_TYPE_CLASSIC = "classic"

# Headers que o worker acrescenta ao publicar na dead letter queue.
X_RETRY_COUNT_HEADER = "x-retry-count"
X_ATTEMPTS_HEADER = "x-attempts"
X_FAILURE_REASON_HEADER = "x-failure-reason"
X_ORIGINAL_EXCHANGE_HEADER = "x-original-exchange"
X_ORIGINAL_ROUTING_KEY_HEADER = "x-original-routing-key"
X_FAILED_AT_HEADER = "x-failed-at"

# Contador do comando de replay (`python -m app.worker.replay`). Nao e o
# x-death: sobrevive a um novo ciclo de retry/DLX porque o worker o copia
# ao republicar na dead letter exchange. Ao atingir o teto a mensagem fica
# na DLQ em vez de voltar para a fila de trabalho.
X_DLQ_REPLAY_COUNT_HEADER = "x-dlq-replay-count"

# Chave de payload que forca a falha do processamento (usada em demos e testes).
FORCE_FAILURE_KEY = "force_failure"

# Valor de 'reason' em x-death que indica nack/reject (e nao expiracao de TTL).
DEATH_REASON_REJECTED = "rejected"
