from contextlib import contextmanager

#Fixed when JVM starts: settings them from inside the app has no effect.

LAUNCH_ONLY = (
    "spark.executor.", 
    "spark.driver.", 
    "spark.cores.max", 
    "spark.master",
    "spark.jars", 
    "spark.submit.", 
    "spark.dynamicAllocation.",
    "spark.plugins",
    "spark.sql.extensions", 
    "spark.sql.catalog",
    "spark.sql.warehouse.dir",
)

def parse_conf(pairs: list[str]) -> dict[str, str]:
    
    conf = {}
    
    for pair in pairs:
        key, sep, value = pair.partition("=")
        key = key.strip()
        
        if not sep or not key:
            raise ValueError(f"Expected KEY=VALUE, got {pair!r}")
        
        if key.startswith(LAUNCH_ONLY):
            raise ValueError(f"{key} is fixed at launch; set it with conf = on the DAG task")
        
        conf[key] = value.strip()
        
    return conf

def add_conf_argument(parser) -> None:
    parser.add_argument(
        "--runtime-conf", action= "append", default = [], metavar="KEY=VALUE",
        help="Session SQL conf applied before the job runs (repeatable)"
    )
    
@contextmanager
def session_conf(spark, conf: dict[str, str] | None):
    
    """ Sets conf for the bloc and restores the previous values afterwards."""
    
    conf = conf or {}
    previous = {k: spark.conf.get(k, None) for k in conf}
    
    for key, value in conf.items():
        spark.conf.set(key, value)
        
    try:
        yield
    finally:
        for key, old in previous.items():
            if old is None:
                spark.conf.unset(key)
                
            else:
                spark.conf.set(key, old)