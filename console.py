import argparse
import json
import os
import sqlite3
import threading
import uuid

import paho.mqtt.client as mqtt

p=argparse.ArgumentParser(description="Terminal de teste; não é WhatsApp.")
p.add_argument("command",nargs="?",help="Mensagem ao agente; sem argumento, escuta respostas e alertas.")
p.add_argument("--cenario",choices=["calor","normal"],help="Muda o cenário do sensor.")
args=p.parse_args()
if args.command == "/auditoria":
    db = sqlite3.connect(os.getenv("DB", "quarto.sqlite"))
    try:
        rows = db.execute(
            "select datetime(ts, 'unixepoch'), actor, request, interpretation, result "
            "from audit order by rowid desc limit 12"
        )
        for row in rows:
            print(" | ".join(row))
    finally:
        db.close()
    raise SystemExit
subscribed,reply=threading.Event(),threading.Event()
c=mqtt.Client(mqtt.CallbackAPIVersion.VERSION2)
def connected(client,*_):
    client.subscribe("bot/saida",qos=1)
def received(client,userdata,msg):
    if msg.retain:
        return
    print(msg.payload.decode(),flush=True)
    if json.loads(msg.payload).get("kind")=="reply":
        reply.set()
c.on_connect=connected
c.on_subscribe=lambda *_: subscribed.set()
c.on_message=received
c.connect(os.getenv("MQTT_HOST","localhost"),int(os.getenv("MQTT_PORT","1883")))
c.loop_start()
try:
    if not subscribed.wait(5):
        raise SystemExit("Não foi possível assinar o tópico de saída.")
    if args.cenario:
        c.publish("quarto/simular/"+args.cenario,"PRESS",qos=1).wait_for_publish(5)
    elif args.command:
        c.publish("bot/entrada",json.dumps({"id":uuid.uuid4().hex,"sender":os.getenv("OPERATOR","demo"),"text":args.command}),qos=1).wait_for_publish(5)
        if not reply.wait(115):
            raise SystemExit("Nenhuma resposta. Veja os logs de app e os limites de mensagens.")
    else:
        print("Escutando bot/saida — Ctrl+C para sair.",flush=True)
        threading.Event().wait()
except KeyboardInterrupt:
    pass
finally:
    c.disconnect()
    c.loop_stop()
