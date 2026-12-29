# Fouine

Moteur de recherche indépendant, auto-hébergé : **son propre robot d'exploration, son propre index, son propre classement**.
Aucune API Google/Bing, aucune dépendance : seulement Python 3.9+ (SQLite FTS5 est inclus dans Python).

## Sur GitHub (sans rien installer sur ton PC)

1. Crée un dépôt **public** et envoie-y le contenu de ce dossier (glisser-déposer dans *Add file → Upload files* marche).
2. *Settings → Pages → Source* : **GitHub Actions**.
3. Mets tes sites de départ dans `sites.txt`.
4. *Actions → Fouine → Run workflow*.

GitHub explore les sites, construit l'index et publie le moteur sur `https://<ton-pseudo>.github.io/<dépôt>/`.
Le workflow repasse chaque lundi : il reprend l'index précédent, explore de nouvelles pages et rafraîchit celles de plus de 7 jours.
Dans la version GitHub, la recherche se fait dans le navigateur ; pour garder le site léger, seuls les 4 000 premiers caractères de chaque page sont gardés (`--max-chars`).

## Démarrer en local

```sh
python fouine.py serve          # ou double-clic sur lancer.bat (Windows) / ./lancer.sh (Linux)
```
Ouvre http://127.0.0.1:8080, clique sur le globe **Explorer le web**, colle des sites de départ, lance.

En ligne de commande :
```sh
python fouine.py crawl https://wiki.archlinux.org https://developer.mozilla.org/fr/ --max-pages 2000
python fouine.py crawl --file sites.txt --open-web --max-depth 2   # suit aussi les liens vers d'autres sites
python fouine.py crawl                                             # reprend la file là où elle s'est arrêtée
python fouine.py search "clé ssh"
python fouine.py stats
```

## Comment ça marche

| Étape | Ce que fait Fouine |
|---|---|
| Exploration | Plusieurs fils en parallèle, 1 requête/s max par site, respect de `robots.txt`, `Crawl-delay`, `noindex`, `nofollow`, lecture des `sitemap.xml` |
| Nettoyage | Retire scripts, menus, pieds de page ; normalise les URL (paramètres `utm_*` supprimés) ; ignore doublons et pages `canonical` |
| Index | SQLite FTS5 : titre, intertitres, texte, texte des liens entrants, mots de l'URL — insensible aux accents |
| Classement | BM25 pondéré par champ × PageRank calculé sur les liens + bonus titre / page d'accueil + 2 résultats max par site en tête |
| Recherche | `"phrase exacte"`, `-exclure`, `site:domaine`, pluriels, correction orthographique automatique, suggestions |

Tout est dans `fouine.db`. Pour repartir de zéro : supprime ce fichier.

## Bon à savoir
- L'index ne contient que ce que tu as exploré : quelques milliers de pages bien choisies valent mieux qu'un crawl au hasard.
- Le serveur écoute seulement sur ta machine (`127.0.0.1`). `--host 0.0.0.0` pour l'ouvrir au réseau local.
- Sites en JavaScript pur (pages vides sans JS) : non indexables sans navigateur.
