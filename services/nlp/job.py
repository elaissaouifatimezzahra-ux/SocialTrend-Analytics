from socialtrend.nlp_job import execute
import argparse

if __name__=='__main__':
    parser=argparse.ArgumentParser();parser.add_argument('--mode',required=True);parser.add_argument('--run-id',required=True)
    args=parser.parse_args();execute(args.mode,args.run_id)
