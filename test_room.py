import tempfile
import unittest

from app import OP, Room


class Tests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.now = 10000.
        self.sent = []
        self.room = Room(self.tmp.name + "/room.sqlite", lambda *x:self.sent.append(x), clock=lambda:self.now)

    def tearDown(self):
        self.room.db.close()
        self.tmp.cleanup()

    def send(self, text, id="1", owner=OP):
        self.room.message(dict(sender=owner, text=text, id=id))
        return self.sent[-1][1]["text"]

    def test_confirmation_and_audit(self):
        self.assertIn("Confirma",self.send("/ligar 23"))
        self.assertFalse(self.room.on)
        self.assertIn("ligado",self.send("SIM","2"))
        self.assertEqual(self.room.target,23)
        self.assertEqual(2,self.room.db.execute("select count(*) from audit").fetchone()[0])

    def test_invalid_action(self):
        self.assertIn("recusado",self.send("/ligar 12"))
        self.assertIsNone(self.room.pending)

    def test_wrong_actor_duplicate_and_rate(self):
        self.room.message(dict(sender="desconhecido",text="/status",id="x"))
        self.assertEqual([],self.sent)
        self.send("/status")
        self.send("/status")
        self.assertEqual(1,len(self.sent))
        for n in range(2,11):
            self.send("/status", str(n))
        self.assertEqual(8,len(self.sent))

    def test_expiration(self):
        self.send("/ligar 23")
        self.now+=91
        self.assertIn("Não há",self.send("SIM","2"))
        self.assertFalse(self.room.on)

    def test_absence_and_runtime_limit(self):
        self.room.away=True
        self.room.temp=31
        self.room.tick()
        self.assertTrue(self.room.on)
        self.assertLess(self.room.temp,31)
        self.room.temp=25.5
        self.room.rh=60
        self.room.tick()
        self.assertFalse(self.room.on)
        self.now+=61
        self.room.temp=32
        self.room.tick()
        self.assertTrue(self.room.on)
        self.now+=1201
        self.room.tick()
        self.assertFalse(self.room.on)
        self.assertGreater(self.room.cooldown,self.now)

    def test_history_and_real_values(self):
        self.room.output()
        self.now+=4
        self.room.temp=33
        self.room.output()
        self.assertIn("média 30.0",self.room.execute("consultar_historico",{"sensor":"temperatura","horas":1}))

    def test_tool_protocol_stub(self):
        calls=[{"function":{"name":"ler_sensor","arguments":{"nome":"ambos"}}}]
        requests = []
        def model(messages):
            requests.append(messages)
            return {"role":"assistant","tool_calls":calls}
        self.room.model = model
        self.assertIn("27.0", self.send("Como está meu quarto?"))
        self.assertEqual(len(requests), 1)

    def test_mode_confirmation_and_cancel(self):
        self.assertIn("Confirma", self.send("/ausente on"))
        self.assertFalse(self.room.away)
        self.assertIn("cancelada", self.send("NÃO", "2"))
        self.assertFalse(self.room.away)
        self.send("/ausente on", "3")
        self.assertIn("ativado", self.send("SIM", "4"))
        self.room.temp = 31
        self.room.tick()
        self.assertTrue(self.room.on)

    def test_ha_readings_and_fallback(self):
        self.room.read_ha = lambda: {"temperatura": 29.4, "umidade": 63}
        self.assertIn("29.4 °C, umidade 63.0%", self.send("/status"))
        self.assertIn("Home Assistant", self.sent[-1][1]["text"])
        def unavailable():
            raise TimeoutError
        self.room.read_ha = unavailable
        self.assertIn("HA indisponível", self.send("/status", "2"))

    def test_rejects_conditional_and_multiple_mutations(self):
        air = {"function": {"name":"controlar_ar", "arguments":{"acao":"ligar", "alvo":23}}}
        away = {"function": {"name":"modo_ausente", "arguments":{"ativo":True}}}
        self.room.model = lambda _: {"tool_calls": [air]}
        self.assertIn("condicionais", self.send("Ligue o ar se o quarto estiver quente"))
        self.room.model = lambda _: {"tool_calls": [air, away]}
        self.assertIn("Uma alteração", self.send("Ligue o ar e ative o modo ausente", "2"))
        self.assertIsNone(self.room.pending)

    def test_scenario_feedback_and_dashboard_decimal_target(self):
        self.room.dashboard("quarto/simular/calor", "PRESS")
        self.assertIn(("quarto/cenario", "Onda de calor", True), self.sent)
        self.room.dashboard("quarto/ar/target/set", "23.0")
        self.assertEqual(self.room.target, 23)
        self.room.dashboard("quarto/simular/normal", "PRESS")
        self.assertIn(("quarto/cenario", "Normal", True), self.sent)

    def test_cannot_shorten_active_cooldown(self):
        self.room.cooldown = self.now + 300
        self.room.dashboard("quarto/ar/mode/set", "off")
        self.assertEqual(self.room.cooldown, self.now + 300)

    def test_model_failure_and_allowlist(self):
        def broken(_):
            raise TimeoutError
        self.room.model=broken
        self.assertIn("/status",self.send("oi"))
        self.room.model=lambda _:{"tool_calls":[{"function":{"name":"mqtt_publish","arguments":{"topic":"qualquer"}}}]}
        self.assertIn("recusado",self.send("execute isso","2"))

if __name__=="__main__":
    unittest.main()
