# Board RPG
Variáveis de ambiente (Render > Environment):
- MASTER_PASSWORD: senha do mestre. Sem ela, todos são mestre (sem donos de peão).
- UPSTASH_REDIS_REST_URL e UPSTASH_REDIS_REST_TOKEN: salvam o estado (Upstash Redis, plano grátis). Sem elas, salva em arquivo, que se perde quando o Render reinicia.
Link de sala: /?sala=nome

Atalhos: Ctrl+Z desfaz sua última ação; Shift+clique ou clique longo no mapa faz um ping; roda do mouse dá zoom, arrastar o mapa move.
