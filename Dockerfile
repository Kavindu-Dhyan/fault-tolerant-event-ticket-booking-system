# MEMBER 3 - one image used by all 5 nodes
FROM python:3.12-slim
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY common/ common/
COPY member1_time/ member1_time/
COPY member2_consensus/ member2_consensus/
COPY member3_fault_tolerance/ member3_fault_tolerance/
COPY member4_replication/ member4_replication/
COPY node.py .
CMD ["python", "-u", "node.py"]
