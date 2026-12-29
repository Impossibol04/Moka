# moka

Moteur de recherche **indépendant** : son propre robot (MokaBot), son propre index, son propre classement.
Aucune API Google ou Bing. Python 3.9+ seulement, aucune dépendance.

Chaque nuit, GitHub Actions lance un passage d'exploration de 5 h : MokaBot reprend la file là où il s'était arrêté,
suit les liens vers de nouveaux sites, rafraîchit les vieilles pages, puis publie le moteur sur GitHub Pages.
**L'index grandit tout seul, jour après jour.**

## Mise en ligne (2 minutes)

1. Crée un dépôt **public** et envoie-y tout le contenu du dossier, y compris `.github/`.
2. *Settings → Pages → Source* : **GitHub Actions**.
3. *Actions → moka → Run workflow* pour le premier passage.

Le moteur est en ligne sur `https://<pseudo>.github.io/<dépôt>/`.

## Comment il explore « tout »

- **Web ouvert** : tout lien vers un nouveau site ajoute ce site à la file.
- **Priorité aux sites nouveaux** : les premières pages de chaque site passent avant les pages profondes d'un site déjà connu → Moka s'étale sur des milliers de sites au lieu d'en vider un seul.
- **Poli** : `robots.txt`, `Crawl-delay`, 1 requête/s max par site, 200 pages max par site et par passage, `noindex` / `nofollow` respectés.
- **Propre** : doublons, pages `canonical`, paramètres de pistage, pages de connexion/panier ignorés.
- **Classement** : BM25 (titre, intertitres, texte, texte des liens entrants, URL) × popularité des sites (PageRank entre sites) × liens entrants.

## Taille

Le site publié est un index inversé **découpé en 1 024 morceaux** : une recherche ne télécharge que quelques fichiers.
Les 300 000 pages les mieux classées sont publiées (`--max-docs`). La base complète reste dans le cache GitHub.

## En local (facultatif)

```sh
python moka.py crawl --file sites.txt --open-web --minutes 30
python moka.py serve          # http://127.0.0.1:8080
python moka.py search "clé ssh"
python moka.py stats
```

## Limites
- GitHub limite un passage à 6 h et le cache à 10 Go par dépôt : au-delà de quelques millions de pages, il faudra un serveur.
- Le cache GitHub est supprimé après 7 jours sans utilisation : si le workflow s'arrête une semaine, l'index repart de zéro.
- Les sites entièrement en JavaScript apparaissent vides.
