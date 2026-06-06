import streamlit as st
import pika
import json
import uuid
import sqlite3
import pandas as pd
import plotly.express as px
from config import RABBITMQ_HOST, QUEUE_SUBMISSIONS, QUEUE_RESULTS

st.set_page_config(page_title="Corretor ENEM IA", page_icon="📝", layout="wide")
st.title("📝 Sistema Autoadaptativo MAPE-K")

if "resultados" not in st.session_state:
    st.session_state["resultados"] = []

tab_correcao, tab_analytics = st.tabs(["📝 Avaliação e Submissão", "📈 Analytics & Histórico"])

with tab_correcao:
    with st.sidebar:
        st.header("Nova Redação")
        nome = st.text_input("Nome do Aluno")
        texto = st.text_area("Digite a redação aqui...", height=250)
        
        if st.button("Enviar para Correção"):
            if nome and texto:
                try:
                    conn = pika.BlockingConnection(pika.ConnectionParameters(host=RABBITMQ_HOST))
                    ch = conn.channel()
                    ch.queue_declare(queue=QUEUE_SUBMISSIONS, durable=True)
                    essay = {"id": str(uuid.uuid4()), "aluno": nome, "texto": texto}
                    ch.basic_publish(exchange="", routing_key=QUEUE_SUBMISSIONS, body=json.dumps(essay))
                    conn.close()
                    st.success("Enviado com sucesso para o MAPE-K!")
                except Exception as e:
                    st.error(f"Erro de conexão: {e}")
            else:
                st.warning("Preencha todos os campos!")
        
        st.divider()
        
        # 🔥 BOTÃO DE CAOS MANTIDO
        st.header("🔥 Chaos Engineering")
        st.caption("Simule um pico de acessos simultâneos para avaliar a elasticidade do MAPE-K em tempo real.")
        vol_caos = st.slider("Volume de Redações simultâneas", 5, 100, 20)
        
        if st.button("🚨 Disparar Pico de Tráfego"):
            try:
                conn = pika.BlockingConnection(pika.ConnectionParameters(host=RABBITMQ_HOST))
                ch = conn.channel()
                ch.queue_declare(queue=QUEUE_SUBMISSIONS, durable=True)
                for i in range(vol_caos):
                    essay = {
                        "id": str(uuid.uuid4()), 
                        "aluno": f"Caos_Aluno_{i}", 
                        "texto": "A revolução tecnológica do século XXI trouxe consigo a popularização da IA..."
                    }
                    ch.basic_publish(exchange="", routing_key=QUEUE_SUBMISSIONS, body=json.dumps(essay))
                conn.close()
                st.success(f"Pico de {vol_caos} redações injetado com sucesso! Vá para a aba de Analytics e atualize os gráficos.")
            except Exception as e:
                st.error("Erro ao conectar no RabbitMQ.")

    st.subheader("📊 Resultados da Avaliação (AWS Bedrock)")
    
    col_btn1, col_btn2 = st.columns([2, 8])
    if col_btn1.button("🔄 Atualizar Resultados"):
        try:
            conn = pika.BlockingConnection(pika.ConnectionParameters(host=RABBITMQ_HOST))
            ch = conn.channel()
            # 🟢 LÊ DA NOVA FILA EXCLUSIVA DO FRONTEND (À prova do monitor!)
            ch.queue_declare(queue="frontend_results", durable=True)
            
            while True:
                method, _, body = ch.basic_get(queue="frontend_results")
                if method:
                    res = json.loads(body.decode("utf-8"))
                    st.session_state["resultados"].insert(0, res)
                    ch.basic_ack(method.delivery_tag)
                else:
                    break
            conn.close()
        except Exception as e:
            st.error(f"Erro ao ler fila: {e}")

    if col_btn2.button("🗑️ Limpar Tela"):
        st.session_state["resultados"] = []

    if not st.session_state["resultados"]:
        st.info("Nenhuma correção pendente. Submeta uma redação e clique em 'Atualizar Resultados'.")
    else:
        for res in st.session_state["resultados"]:
            with st.container():
                st.divider()
                col_nota, col_dados = st.columns([1, 4])
                with col_nota:
                    st.metric("Nota Final", res.get("nota", 0))
                with col_dados:
                    st.markdown(f"**Aluno:** {res.get('aluno', 'Anônimo')} | **Tempo na Nuvem:** {res.get('tempo', 0)}s")
                    comps = res.get("competencias", {})
                    st.markdown(f"`C1: {comps.get('c1')} | C2: {comps.get('c2')} | C3: {comps.get('c3')} | C4: {comps.get('c4')} | C5: {comps.get('c5')}`")
                    st.success(f"**Feedback da IA:** {res.get('feedback_curto')}")

with tab_analytics:
    st.header("Auditoria do Motor MAPE-K")
    if st.button("🔄 Atualizar Gráficos"):
        pass

    try:
        conn_db = sqlite3.connect("mapek.db")
        df_decisoes = pd.read_sql_query("SELECT * FROM decisions", conn_db)
        
        if not df_decisoes.empty:
            df_decisoes['fila'] = df_decisoes['justification'].str.extract(r'fila=(\d+)').astype(float)
            
            col_graf1, col_graf2 = st.columns(2)
            
            with col_graf1:
                st.subheader("Elasticidade (Workers Ativos)")
                st.line_chart(df_decisoes['workers_after'])
                
            with col_graf2:
                st.subheader("Matriz de Dispersão")
                fig = px.scatter(df_decisoes, x="fila", y="workers_after", color="action",
                                 title="Correlação: Fila vs Workers",
                                 labels={"fila": "Fila", "workers_after": "Workers"})
                st.plotly_chart(fig, width="stretch")

            st.subheader("📋 Log Histórico de Decisões")
            st.dataframe(df_decisoes[['id', 'timestamp', 'action', 'workers_before', 'workers_after', 'justification']].sort_values(by='id', ascending=False), width="stretch")
        else:
            st.info("Banco de dados vazio. Gere tráfego para visualizar as métricas.")
        conn_db.close()
    except Exception as e:
        st.warning(f"Aguardando banco de dados...")