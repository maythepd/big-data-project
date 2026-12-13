FROM openaq-spark:latest
COPY jars/*.jar /opt/spark/jars/
WORKDIR /app
COPY src/ src/
ENV PYTHONPATH=/app:/opt/spark/python:/opt/spark/python/lib/py4j-0.10.9.7-src.zip
USER 185
ENTRYPOINT ["/opt/spark/bin/spark-submit"]
CMD ["--master","local[2]","--driver-memory","768m","--conf","spark.ui.enabled=false","src/streaming/consumer.py"]
