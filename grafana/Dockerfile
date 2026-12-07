FROM grafana/grafana:11.6.0

USER root
RUN grafana cli --pluginsDir /var/lib/grafana/plugins plugins install grafana-clickhouse-datasource 4.8.0 \
    && chown -R 472:0 /var/lib/grafana/plugins
USER 472
