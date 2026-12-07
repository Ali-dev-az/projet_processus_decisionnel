
FROM apache/kafka:4.1.2

USER root

# Dossier des plugins Kafka Connect
RUN mkdir -p /opt/kafka/plugins/mqtt

# Copier le connecteur MQTT dans l'image
COPY plugins/mqtt/ /opt/kafka/plugins/mqtt/

USER appuser

CMD ["/opt/kafka/bin/connect-distributed.sh", "/opt/kafka/config/connect-distributed.properties"]
