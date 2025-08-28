#!/usr/bin/env python3
"""
Script simples para descobrir tópicos MQTT disponíveis.
Lê configurações do arquivo .env e exibe tópicos na tela.
"""

import os
import time
from typing import Set
import paho.mqtt.client as mqtt
from dotenv import load_dotenv



class SimpleTopicDiscoverer:
    def __init__(self):
        # Carregar variáveis do arquivo .env
        load_dotenv()
        
        # Configurações do .env
        self.broker = os.getenv('HOST_IP', 'localhost')
        self.port = int(os.getenv('HOST_PORT', '1883'))
        self.username = os.getenv('MQTT_USERNAME')
        self.password = os.getenv('MQTT_PASSWORD')
        self.timeout = int(os.getenv('DISCOVERY_TIMEOUT', '30'))
        
        self.discovered_topics: Set[str] = set()
        self.client = None
        
    def discover_topics(self) -> Set[str]:
        """Descobre tópicos disponíveis"""
        print(f"🔍 Conectando ao broker: {self.broker}:{self.port}")
        
        # Configurar cliente MQTT
        self.client = mqtt.Client()
        self.client.on_connect = self._on_connect
        self.client.on_message = self._on_message
        
        # Configurar autenticação se existir
        if self.username and self.password:
            self.client.username_pw_set(self.username, self.password)
            print(f"🔐 Usando autenticação: {self.username}")
        
        try:
            # Conectar ao broker
            self.client.connect(self.broker, self.port, 60)
            self.client.loop_start()
            
            # Aguardar descoberta
            print(f"⏳ Aguardando {self.timeout} segundos para descobrir tópicos...")
            time.sleep(self.timeout)
            
            # Parar e desconectar
            self.client.loop_stop()
            self.client.disconnect()
            
            return self.discovered_topics
            
        except Exception as e:
            print(f"❌ Erro de conexão: {e}")
            return set()
    
    def _on_connect(self, client, userdata, flags, rc):
        """Callback quando conecta"""
        if rc == 0:
            print("✅ Conectado com sucesso!")
            # Inscrever em todos os tópicos
            client.subscribe("#")
            print("�� Escutando todos os tópicos...")
        else:
            print(f"❌ Falha na conexão: {rc}")
    
    def _on_message(self, client, userdata, msg):
        """Callback quando recebe mensagem"""
        self.discovered_topics.add(msg.topic)
        print(f"�� Tópico: {msg.topic}")
    
    def show_results(self, topics: Set[str]):
        """Exibe resultados na tela"""
        print("\n" + "="*50)
        print("📋 RESULTADOS DA DESCOBERTA")
        print("="*50)
        
        if topics:
            print(f"🎯 Total de tópicos encontrados: {len(topics)}")
            print("\n📝 Lista de tópicos:")
            for i, topic in enumerate(sorted(topics), 1):
                print(f"  {i:2d}. {topic}")
            # Salvando os tópicos em um arquivo
            with open('topicos_disponiveis.txt', 'w') as f:
                for topic in sorted(topics):
                    f.write(topic + '\n')
            print(f"💾 Tópicos salvos em: topicos_disponiveis.txt")
        else:
            print("⚠️  Nenhum tópico foi descoberto!")
            print("\n💡 Possíveis causas:")
            print("   • Broker não está rodando")
            print("   • Não há mensagens sendo publicadas")
            print("   • Credenciais incorretas")
            print("   • Timeout muito baixo")
        
        print("="*50)

def main():
    """Função principal"""
    print("🔍 MQTT Topic Discoverer - Versão Simples")
    print("="*50)
    
    # Criar descobridor
    discoverer = SimpleTopicDiscoverer()
    
    # Mostrar configurações
    print(f"📡 Broker: {discoverer.broker}")
    print(f"�� Porta: {discoverer.port}")
    print(f"⏱️  Timeout: {discoverer.timeout} segundos")
    print("="*50)
    
    # Executar descoberta
    topics = discoverer.discover_topics()
    
    # Mostrar resultados
    discoverer.show_results(topics)

if __name__ == "__main__":
    main()