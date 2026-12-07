# Front - aplicacion web del sistema (Release 2).
# Contexto de compilacion: la carpeta "WaterManagement Release 2"
#   docker build -f Front/Dockerfile -t wm-front .
FROM node:20-alpine
WORKDIR /app
COPY Front/package.json ./
RUN npm install --omit=dev
COPY Front/server.js ./
COPY Front/public ./public
ENV WM_FRONT_PORT=3000
EXPOSE 3000
CMD ["node", "server.js"]
