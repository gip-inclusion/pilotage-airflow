with emplois as (
    select * from {{ ref('stg_emplois__structures') }}
),

asp as (
    select * from {{ ref('stg_asp__structures') }}
),

-- dispositifs et contrat passerelle des annexes financières de la structure mère, par type de SIAE
asp_mesures as (
    select
        af.id_structure,
        m.type_siae,
        bool_or(m.dispositif = 'DC') as is_dispositif_dc,
        bool_or(m.dispositif = 'MP') as is_dispositif_mp,
        bool_or(
            m.is_contrat_passerelle
            and current_date between af.date_debut_annexe and af.date_fin_effet
        )                            as is_contrat_passerelle_en_cours
    from {{ ref('int_asp__annexe_financiere') }} as af
    inner join {{ ref('int_asp__mesure') }} as m
        on af.mesure_dispositif_id = m.mesure_dispositif_id
    group by af.id_structure, m.type_siae
),

final as (
    select
        emp.uid,
        emp.id,
        emp.id_asp           as id_strct_mere,
        emp.nom              as nom_emplois,
        emp.type,
        emp.date_inscription as date_inscription_emplois,
        emp.active,
        emp.source,
        am.is_dispositif_dc,
        am.is_dispositif_mp,
        am.is_contrat_passerelle_en_cours,
        case
            when emp.convention_asp_active then 'Oui'
            when not emp.convention_asp_active then 'Non'
            else 'Sans convention'
        end                  as conventionnee,
        case
            when emp.source = 'Export ASP' then asp.structure_denomination
        end                  as nom_asp,
        case
            when emp.source = 'Export ASP' then coalesce(asp.structure_siret_actualise::text, emp.siret)
            else emp.siret
        end                  as siret,
        case
            when emp.source = 'Export ASP' then coalesce(asp.structure_code_naf, emp.code_naf)
            else emp.code_naf
        end                  as code_naf,
        case
            when emp.source = 'Export ASP' then coalesce(asp.structure_adresse_admin_code_insee, emp.code_commune_c1)
            else emp.code_commune_c1
        end                  as code_commune
    from emplois as emp
    left join asp as asp
        on emp.id_asp = asp.structure_id_siae
    left join asp_mesures as am
        on
            emp.source = 'Export ASP'
            and emp.id_asp = am.id_structure
            and emp.type = am.type_siae
)

select * from final
