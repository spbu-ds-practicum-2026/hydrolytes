FROM nginx:1.27-alpine
COPY services/web-client/public /usr/share/nginx/html
COPY config/users.json /usr/share/nginx/html/users.json

RUN printf 'server {\n  listen 80;\n  location /v1/ { proxy_pass http://api-gateway:8081/v1/; proxy_set_header Host $host; }\n  location /health { proxy_pass http://api-gateway:8081/health; }\n  location / { root /usr/share/nginx/html; try_files $uri /index.html; }\n}\n' > /etc/nginx/conf.d/default.conf
