# part 3 (graph). same image as part 1 (spark 3.5, python 3.11, java 17, pandas, matplotlib, networkx).
# graphframes is a spark package, like in the course graph TP, so we don't pip install it.
FROM jupyter/pyspark-notebook

# so "python part3/src/build_graph.py" finds pyspark (notebooks find it anyway)
ENV PYTHONPATH=/usr/local/spark/python:/usr/local/spark/python/lib/py4j-0.10.9.7-src.zip

# start spark once while building, so the graphframes jar is already in the image
# (same trick as the delta download in the TP). then the notebooks also work offline.
# the version must be the same as in src/graph_common.py
COPY warmup.py /tmp/warmup.py
RUN python /tmp/warmup.py
