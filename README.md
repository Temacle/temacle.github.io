# Temacle

De quin any és aquest temacle? Joc de música en català per equips: https://temacle.github.io

La llista de cançons és a `index.html` (constant `RAW`).

## Cartes impreses

Els QR de les cartes obren `https://temacle.github.io/?c=CODI`. El codi és l'identificador de Deezer: `(id × 37 + 4242)` en base 36.
No s'ha de canviar ni la fórmula ni l'adreça, perquè les cartes ja impreses deixarien de funcionar.

## Servidor de missatges

`servidor/worker.js` és un Worker de Cloudflare (nom `temacle`, Durable Object `Sala`). El joc el fa servir alhora que un servidor MQTT públic: si en cau un, la partida continua per l'altre.
