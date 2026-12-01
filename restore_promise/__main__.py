import argparse,json
from .store import database,prior,event,engine_var
from . import snapshot,hold,restore,promise,exercise,rehydration

HANDLERS={'snapshot':snapshot.accept,'hold':hold.apply,'policy':hold.retain,
          'delete':promise.deletion,'clone':restore.clone,'restore':restore.evaluate,
          'promise':promise.issue,'release':promise.release,'exercise':exercise.run,
          'report':lambda c,x:exercise.report(c,x['promise_id'],x['at']),
          'rehydrate':rehydration.open_task,'pump':rehydration.pump,
          'cancel':rehydration.cancel}

# Process commands advance the simulated clock; their result depends on when
# they run, so they bypass the idempotent event journal instead of being
# pinned to the outcome of a first call.
PROCEDURAL=frozenset({'pump'})

def run(db,command,payload,engine=None):
    token=engine_var.set(engine) if engine is not None else None
    try:
        with database(db) as con:
            if command in PROCEDURAL:
                return HANDLERS[command](con,payload)
            old=prior(con,payload['event_id'])
            if old:
                if old[0]!=payload: raise ValueError('event identity reused with different payload')
                return old[1]
            result=HANDLERS[command](con,payload)
            event(con,command,payload,result)
            return result
    finally:
        if token is not None:engine_var.reset(token)

def main():
    ap=argparse.ArgumentParser(); ap.add_argument('command',choices=sorted(HANDLERS))
    ap.add_argument('--fixture',required=True); ap.add_argument('--db',default='snapshot-chain.sqlite')
    args=ap.parse_args()
    with open(args.fixture,encoding='utf8') as fh: payload=json.load(fh)
    print(json.dumps(run(args.db,args.command,payload),ensure_ascii=False,sort_keys=True))

if __name__=='__main__':main()
