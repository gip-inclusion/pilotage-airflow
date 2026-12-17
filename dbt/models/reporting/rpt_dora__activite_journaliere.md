{% docs rpt_dora__activite_journaliere %}

Ce modèle décrit l'activité de DORA du lundi au vendredi. Il fournit à MetricFlow les nombres
quotidiens d'orientations et d'IMER pour calculer les moyennes journalières hors week-end.

Le calendrier va du premier événement de `rpt_dora__orientations` ou `rpt_dora__imer` jusqu'à
hier inclus. Pour chaque combinaison de profil, d'origine, de département et de région observée dans
ces rapports, le modèle conserve une ligne par jour de semaine, avec un zéro pour chaque
indicateur sans activité ce jour-là. Les jours fériés qui tombent en semaine sont inclus.

### Calcul des moyennes dans MetricFlow

Pour chaque indicateur, MetricFlow additionne les événements retenus par les filtres et
divise ce total par le nombre de dates distinctes de la période présentes dans le modèle.
Un lundi sans activité compte donc dans la moyenne. Si plusieurs départements sont
sélectionnés, ce lundi compte une seule fois. Une période limitée au week-end donne `NULL`.
Vérifier la fraîcheur des deux rapports avant d'interpréter une moyenne de zéro.

### Consulter les moyennes avec MetricFlow

Après le passage de `dbt_dora`, modifier `jours` pour choisir le nombre de jours calendaires
jusqu'à hier inclus.

{% raw %}
```sh
jours=30
mf query --metrics dora_orientations_moyenne_journaliere,dora_imer_moyenne_journaliere \
  --where "{{ TimeDimension('activite_dora__date_jour', 'day') }} between current_date - ${jours} and current_date - 1"
```

Les filtres disponibles sont `activite_dora__user_kind`, `activite_dora__origin_source`
ainsi que `activite_dora__departement` et `activite_dora__region`. La géographie est celle du service pour les orientations
et de la structure ciblée pour les IMER. Pour ventiler les deux moyennes par région, ajouter
`--group-by activite_dora__region` à la commande ci-dessus.

Pour comparer deux départements sur un profil donné en septembre 2026, bornes incluses :

```sh
mf query --metrics dora_orientations_moyenne_journaliere,dora_imer_moyenne_journaliere \
  --start-time 2026-09-01 --end-time 2026-09-30 \
  --where "{{ Dimension('activite_dora__user_kind') }} = 'accompagnateur'" \
  --where "{{ Dimension('activite_dora__departement') }} in ('69', '75')" \
  --group-by activite_dora__departement
```
{% endraw %}

{% enddocs %}
