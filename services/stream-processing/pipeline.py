"""spark-submit entrypoint; implementation shared through the socialtrend package."""
from socialtrend.spark_job import execute
import argparse

if __name__=='__main__':
    p=argparse.ArgumentParser();p.add_argument('--run-id',required=True)
    p.add_argument('--mode',choices=['stream','resume','batch','publish','retention'],required=True)
    a=p.parse_args();execute(a.mode,a.run_id)
