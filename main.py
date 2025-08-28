#!/usr/bin/env python3
"""
Programa MQTT que escuta tópicos e salva mensagens em arquivos JSON usando TinyDB.
Cria novos arquivos a cada 10 minutos de log.
Lê configurações do arquivo .env e tópicos do arquivo topicos_dispositivos.txt
"""

import os
import json
import time
import logging
from datetime import datetime, timedelta
from typing import Dict, Any, List
import threading
from pathlib import Path

import paho.mqtt.client as mqtt
from dotenv import load_dotenv

# Configuração de logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

class MQTTLogger:
    def __init__(self):
        # Carregar variáveis do arquivo .env
        load_dotenv()
        
        # Configurações das variáveis de ambiente
        self.mqtt_broker = os.getenv('HOST_IP', 'localhost')
        self.mqtt_port = int(os.getenv('HOST_PORT', '1883'))
        self.mqtt_username = os.getenv('MQTT_USERNAME')
        self.mqtt_password = os.getenv('MQTT_PASSWORD')
        self.log_directory = os.getenv('LOG_DIRECTORY', './logs')
        self.log_interval_minutes = int(os.getenv('LOG_INTERVAL_MINUTES', '10'))
        
        # Ler tópicos do arquivo topicos_dispositivos.txt
        self.mqtt_topics = self._load_topics_from_file()
        
        # Configurações internas
        self.current_log_file = None
        self.last_rotation = datetime.now()
        self.messages_buffer = []
        self.client = None
        self.is_running = False
        
        # Criar diretório de logs se não existir
        Path(self.log_directory).mkdir(parents=True, exist_ok=True)
        
        # Inicializar cliente MQTT
        self._setup_mqtt_client()
        
    def _load_topics_from_file(self) -> List[str]:
        """Carrega tópicos do arquivo topicos_disponiveis.txt"""
        topics_file = "topicos_disponiveis.txt"
        topics = []
        
        try:
            if os.path.exists(topics_file):
                with open(topics_file, 'r', encoding='utf-8') as f:
                    for line_num, line in enumerate(f, 1):
                        line = line.strip()
                        
                        # Ignorar linhas vazias e comentários
                        if line and not line.startswith('#'):
                            topics.append(line)
                            logger.info(f"Tópico carregado: {line}")
                
                logger.info(f"Carregados {len(topics)} tópicos do arquivo {topics_file}")
            else:
                logger.warning(f"Arquivo {topics_file} não encontrado. Usando tópico padrão '#'")
                topics = ['#']
                
        except Exception as e:
            logger.error(f"Erro ao ler arquivo de tópicos: {e}")
            logger.info("Usando tópico padrão '#'")
            topics = ['#']
            
        return topics
        
    def _setup_mqtt_client(self):
        """Configura o cliente MQTT"""
        self.client = mqtt.Client()
        
        # Configurar callbacks
        self.client.on_connect = self._on_connect
        self.client.on_message = self._on_message
        self.client.on_disconnect = self._on_disconnect
        
        # Configurar autenticação se fornecida
        if self.mqtt_username and self.mqtt_password:
            self.client.username_pw_set(self.mqtt_username, self.mqtt_password)
            
        # Configurar TLS se necessário
        if os.getenv('MQTT_TLS', 'false').lower() == 'true':
            self.client.tls_set()
            
    def _on_connect(self, client, userdata, flags, rc):
        """Callback chamado quando conecta ao broker MQTT"""
        if rc == 0:
            logger.info(f"Conectado ao broker MQTT {self.mqtt_broker}:{self.mqtt_port}")
            
            # Inscrever nos tópicos
            for topic in self.mqtt_topics:
                topic = topic.strip()
                if topic:
                    client.subscribe(topic)
                    logger.info(f"Inscrito no tópico: {topic}")
        else:
            logger.error(f"Falha na conexão MQTT com código: {rc}")
            
    def _on_message(self, client, userdata, msg):
        """Callback chamado quando uma mensagem é recebida"""
        try:
            # Verificar se precisa rotacionar o arquivo de log
            self._check_rotation()
            
            # Preparar dados da mensagem
            message_data = {
                'timestamp': datetime.now().isoformat(),
                'topic': msg.topic,
                'payload': msg.payload.decode('utf-8') if msg.payload else '',
                'qos': msg.qos,
                'retain': msg.retain
            }    
                
            # Adicionar ao buffer
            self.messages_buffer.append(message_data)
            
                
            logger.info(f"Mensagem recebida do tópico {msg.topic}: {message_data['payload'][:100]}...")
            
        except Exception as e:
            logger.error(f"Erro ao processar mensagem: {e}")
            
    def _on_disconnect(self, client, userdata, rc):
        """Callback chamado quando desconecta do broker MQTT"""
        if rc != 0:
            logger.warning(f"Desconexão inesperada do broker MQTT. Código: {rc}")
        else:
            logger.info("Desconectado do broker MQTT")
            
    def _check_rotation(self):
        """Verifica se precisa rotacionar o arquivo de log"""
        now = datetime.now()
        if (now - self.last_rotation).total_seconds() >= self.log_interval_minutes * 60:
            self._rotate_log_file()
            
    def _rotate_log_file(self):
        """Rotaciona o arquivo de log atual"""
        try:
                
            # Gerar nome do novo arquivo
            timestamp = datetime.now().strftime('%Y%m%d_%H%M%S')
            filename = f"mqtt_log_{timestamp}.json"
            filepath = os.path.join(self.log_directory, filename)
            
            
            # Atualizar referências
            self.current_log_file = filepath
            self.last_rotation = datetime.now()
            
            logger.info(f"Novo arquivo de log criado: {filepath}")
            
            # Salvar mensagens do buffer no novo arquivo
            if self.messages_buffer:
                with open(filepath, "w", encoding="utf-8") as f:
                    json.dump(self.messages_buffer, f, ensure_ascii=False, indent=2)
                logger.info(f"Salvas {len(self.messages_buffer)} mensagens do buffer no novo arquivo")
                
        except Exception as e:
            logger.error(f"Erro ao rotacionar arquivo de log: {e}")
            
    def _create_initial_log_file(self):
        """Cria o primeiro arquivo de log"""
        self._rotate_log_file()
        
    def connect(self):
        """Conecta ao broker MQTT"""
        try:
            logger.info(f"Conectando ao broker MQTT {self.mqtt_broker}:{self.mqtt_port}")
            self.client.connect(self.mqtt_broker, self.mqtt_port, 60)
            
            # Criar arquivo de log inicial
            self._create_initial_log_file()
            
            # Iniciar loop em thread separada
            self.is_running = True
            self.client.loop_start()
            
            logger.info("Cliente MQTT iniciado com sucesso")
            
        except Exception as e:
            logger.error(f"Erro ao conectar ao broker MQTT: {e}")
            raise
            
    def disconnect(self):
        """Desconecta do broker MQTT"""
        try:
            self.is_running = False
            if self.client:
                self.client.loop_stop()
                self.client.disconnect()

            logger.info("Cliente MQTT desconectado")
            
        except Exception as e:
            logger.error(f"Erro ao desconectar: {e}")
            
    def run(self):
        """Executa o logger MQTT"""
        try:
            self.connect()
            
            # Manter o programa rodando
            while self.is_running:
                time.sleep(1)
                
        except KeyboardInterrupt:
            logger.info("Interrupção recebida, encerrando...")
        except Exception as e:
            logger.error(f"Erro durante execução: {e}")
        finally:
            self.disconnect()

def main():
    """Função principal"""
    logger.info("Iniciando MQTT Logger...")
    
    # Mostrar configurações
    logger.info("Configurações:")
    logger.info(f"  Broker: {os.getenv('MQTT_BROKER', 'localhost')}")
    logger.info(f"  Porta: {os.getenv('MQTT_PORT', '1883')}")
    logger.info(f"  Diretório de logs: {os.getenv('LOG_DIRECTORY', './logs')}")
    logger.info(f"  Intervalo de rotação: {os.getenv('LOG_INTERVAL_MINUTES', '10')} minutos")
    
    # Criar e executar o logger
    logger_mqtt = MQTTLogger()
    
    # Mostrar tópicos carregados
    logger.info(f"Tópicos configurados ({len(logger_mqtt.mqtt_topics)}):")
    for i, topic in enumerate(logger_mqtt.mqtt_topics, 1):
        logger.info(f"  {i:2d}. {topic}")
    
    logger_mqtt.run()

if __name__ == "__main__":
    main()
