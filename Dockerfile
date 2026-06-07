# UN Comtrade MCP connector — for public hosting.
FROM python:3.12-slim
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY server.py .
ENV MCP_TRANSPORT=http HOST=0.0.0.0
# Required — free Comtrade subscription key (the "comtrade - v1" product):
#   COMTRADE_API_KEY=your_key   (comtradedeveloper.un.org)
# Free tier is rate-limited; the server self-throttles. PORT is injected by host.
CMD ["python", "server.py"]
