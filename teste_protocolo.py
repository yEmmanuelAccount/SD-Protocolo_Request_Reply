import json
import socket
import threading
import unittest

from protocolo_rr import (
    RequestReplyClient,
    RequestReplyServer,
    desempacotar_mensagem,
    empacotar_mensagem,
)

class TestRequestReplyProtocol(unittest.TestCase):
    def setUp(self):
        # a porta 0 faz o SO escolher uma porta livre automaticamente para cada teste
        self.server = RequestReplyServer(host="127.0.0.1", port=0)
        self.server_addr = self.server.addr
        self.server_thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.server_thread.start()
        self.client = RequestReplyClient(timeout=0.3, max_retries=2)

    def tearDown(self):
        self.client.close()
        self.server.shutdown()
        self.server_thread.join(timeout=1.0)

    def test_01_empacotamento_e_desempacotamento(self):
        payload = b'{"a": 10, "b": 20}'
        pacote = empacotar_mensagem(
            msg_type=0,
            request_id=42,
            remote_ref="127.0.0.1:6789",
            operation_id=1,
            arguments=payload,
        )
        dados = desempacotar_mensagem(pacote)

        self.assertEqual(dados["messageType"], 0)
        self.assertEqual(dados["requestId"], 42)
        self.assertEqual(dados["remoteReference"], "127.0.0.1:6789")
        self.assertEqual(dados["operationId"], 1)
        self.assertEqual(dados["arguments"], payload)

    def test_01b_rejeita_pacotes_truncados_e_com_tamanho_incorreto(self):
        with self.assertRaises(ValueError):
            desempacotar_mensagem(b"curto")

        pacote = empacotar_mensagem(0, 1, "127.0.0.1:6789", 1, b"{}")
        with self.assertRaises(ValueError):
            desempacotar_mensagem(pacote[:-1])

    def test_01c_validacao_de_campos_e_utf8(self):
        with self.assertRaises(ValueError):
            empacotar_mensagem(2, 1, "localhost:1", 1, b"{}")
        with self.assertRaises(ValueError):
            desempacotar_mensagem(empacotar_mensagem(0, 1, "x", 1, b"")[:-1] + b"\xff")

    def test_02_operacao_soma_sucesso(self):
        args = json.dumps({"a": 15, "b": 25}).encode("utf-8")
        resposta_bytes = self.client.doOperation(self.server_addr, operation_id=1, arguments=args)
        resposta = json.loads(resposta_bytes.decode("utf-8"))

        self.assertEqual(resposta, {"resultado": 40})

    def test_03_tratamento_erro_parametros_e_operacao(self):
        # parâmetros inválidos (não numéricos)
        args_invalidos = json.dumps({"a": 15, "b": "abc"}).encode("utf-8")
        resp_param = json.loads(
            self.client.doOperation(self.server_addr, operation_id=1, arguments=args_invalidos).decode("utf-8")
        )
        self.assertIn("erro", resp_param)

        # operação inexistente
        args_ok = json.dumps({"a": 1, "b": 2}).encode("utf-8")
        resp_op = json.loads(
            self.client.doOperation(self.server_addr, operation_id=99, arguments=args_ok).decode("utf-8")
        )
        self.assertEqual(resp_op["erro"], "Operacao desconhecida")

        # JSON malformado deve retornar erro estruturado sem encerrar o servidor.
        resp_json = json.loads(
            self.client.doOperation(self.server_addr, operation_id=1, arguments=b"{invalido").decode("utf-8")
        )
        self.assertIn("erro", resp_json)

    def test_04_filtragem_duplicatas_e_historico(self):
        # simula um cliente reenviando manualmente o mesmo requestId=7 duas vezes
        raw_sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        raw_sock.settimeout(1.0)
        try:
            args = json.dumps({"a": 50, "b": 50}).encode("utf-8")
            pacote_duplicado = empacotar_mensagem(
                msg_type=0,
                request_id=7,
                remote_ref=f"{self.server_addr[0]}:{self.server_addr[1]}",
                operation_id=1,
                arguments=args,
            )

            raw_sock.sendto(pacote_duplicado, self.server_addr)
            resp1 = desempacotar_mensagem(raw_sock.recvfrom(4096)[0])

            raw_sock.sendto(pacote_duplicado, self.server_addr)
            resp2 = desempacotar_mensagem(raw_sock.recvfrom(4096)[0])

            self.assertEqual(json.loads(resp1["arguments"]), {"resultado": 100})
            self.assertEqual(json.loads(resp2["arguments"]), {"resultado": 100})
            # a operação deve ter sido executada apenas 1 vez, a 2ª veio do histórico
            self.assertEqual(self.server.execution_count, 1)

            # Uma duplicata antiga tambem deve usar o historico apos outra chamada.
            pacote_novo = empacotar_mensagem(
                msg_type=0,
                request_id=8,
                remote_ref=f"{self.server_addr[0]}:{self.server_addr[1]}",
                operation_id=1,
                arguments=json.dumps({"a": 1, "b": 2}).encode("utf-8"),
            )
            raw_sock.sendto(pacote_novo, self.server_addr)
            raw_sock.recvfrom(4096)
            raw_sock.sendto(pacote_duplicado, self.server_addr)
            resp_antiga = desempacotar_mensagem(raw_sock.recvfrom(4096)[0])
            self.assertEqual(json.loads(resp_antiga["arguments"]), {"resultado": 100})
            self.assertEqual(self.server.execution_count, 2)
        finally:
            raw_sock.close()

    def test_05_cliente_retransmite_e_recebe_resposta(self):
        fake_server = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        fake_server.bind(("127.0.0.1", 0))
        fake_server.settimeout(1.0)
        captured = []

        def responder_apos_retransmissao():
            primeiro, cliente = fake_server.recvfrom(4096)
            captured.append(primeiro)
            segundo, cliente = fake_server.recvfrom(4096)
            captured.append(segundo)
            pedido = desempacotar_mensagem(segundo)
            resposta = empacotar_mensagem(
                1,
                pedido["requestId"],
                pedido["remoteReference"],
                pedido["operationId"],
                b'{"resultado": 3}',
            )
            fake_server.sendto(resposta, cliente)

        thread = threading.Thread(target=responder_apos_retransmissao, daemon=True)
        thread.start()
        retrying_client = RequestReplyClient(timeout=0.1, max_retries=3)
        try:
            result = retrying_client.doOperation(
                fake_server.getsockname(), 1, b'{"a": 1, "b": 2}'
            )
            self.assertEqual(json.loads(result), {"resultado": 3})
            self.assertEqual(len(captured), 2)
            self.assertEqual(captured[0], captured[1])
        finally:
            retrying_client.close()
            fake_server.close()
            thread.join(timeout=1.0)

    def test_05_falha_por_omissao_timeout(self):
        # encerra o servidor antes de enviar a requisição
        self.server.shutdown()
        self.server_thread.join(timeout=1.0)

        args = json.dumps({"a": 1, "b": 2}).encode("utf-8")
        with self.assertRaises(TimeoutError):
            self.client.doOperation(self.server_addr, operation_id=1, arguments=args)

if __name__ == "__main__":
    unittest.main()
