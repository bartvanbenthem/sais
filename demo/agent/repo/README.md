# redwood-autoscaler

The Dedicated autoscaler of Redwood Inference (a fictional company: see demo/rag). Each loop it
reads a Dedicated cluster's queue depth from Prometheus and sets the cluster's replica count
between its pool's minimum and maximum.

```sh
python3 -m unittest discover -v     # the tests; Python 3.10 or later, no packages
```

| Module | What |
|---|---|
| `autoscaler/query.py` | the PromQL queries |
| `autoscaler/metrics.py` | reads the queue depth from Prometheus |
| `autoscaler/decide.py` | how many replicas a queue depth asks for |
| `autoscaler/loop.py` | one step of the loop: read, decide |
