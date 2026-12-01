import argparse,json
from .store import database,prior,event
from . import snapshot,hold,restore,promise,exercise,interpreters,convert

def run(db,command,payload):
    with database(db) as con:
        old=prior(con,payload['event_id'])
        if old:
            if old[0]!=payload: raise ValueError('event identity reused with different payload')
            return old[1]
        handlers={'snapshot':snapshot.accept,'hold':hold.apply,'policy':hold.retain,
                  'delete':promise.deletion,'clone':restore.clone,'restore':restore.evaluate,
                  'promise':promise.issue,'release':promise.release,'exercise':exercise.run,
                  'report':lambda c,x:exercise.report(c,x['promise_id'],x['at']),
                  'interpreter':lambda c,x:(interpreters.register if x.get('action','register')=='register'
                                            else interpreters.retire)(c,x),
                  'convert':lambda c,x:(convert.prepare if x.get('action','prepare')=='prepare'
                                        else convert.resume)(c,x)}
        result=handlers[command](con,payload)
        event(con,command,payload,result)
        return result

def main():
    ap=argparse.ArgumentParser(); ap.add_argument('command',choices=['snapshot','hold','policy','delete','clone','restore','promise','release','exercise','report','interpreter','convert'])
    ap.add_argument('--fixture',required=True); ap.add_argument('--db',default='snapshot-chain.sqlite')
    args=ap.parse_args()
    with open(args.fixture,encoding='utf8') as fh: payload=json.load(fh)
    print(json.dumps(run(args.db,args.command,payload),ensure_ascii=False,sort_keys=True))

if __name__=='__main__':main()
