import argparse,json
from .store import database,prior,event
from . import snapshot,hold,restore,promise,exercise

# Callbacks/objects that drive an in-process exercise but are not part of the
# durable, replayable payload (e.g. ``on_segment`` for a scheduled replacement).
_TRANSIENT=('on_segment',)

def _journal_payload(payload):
    return {key:value for key,value in payload.items() if key not in _TRANSIENT}

def run(db,command,payload):
    with database(db) as con:
        durable=_journal_payload(payload)
        old=prior(con,payload['event_id'])
        if old:
            if old[0]!=durable: raise ValueError('event identity reused with different payload')
            return old[1]
        handlers={'snapshot':snapshot.accept,'hold':hold.apply,'policy':hold.retain,
                  'delete':promise.deletion,'clone':restore.clone,'restore':restore.evaluate,
                  'promise':promise.issue,'release':promise.release,'exercise':exercise.run,
                  'report':lambda c,x:exercise.report(c,x['promise_id'],x['at'])}
        result=handlers[command](con,payload)
        event(con,command,durable,result)
        return result

def main():
    ap=argparse.ArgumentParser(); ap.add_argument('command',choices=['snapshot','hold','policy','delete','clone','restore','promise','release','exercise','report'])
    ap.add_argument('--fixture',required=True); ap.add_argument('--db',default='snapshot-chain.sqlite')
    args=ap.parse_args()
    with open(args.fixture,encoding='utf8') as fh: payload=json.load(fh)
    print(json.dumps(run(args.db,args.command,payload),ensure_ascii=False,sort_keys=True))

if __name__=='__main__':main()
