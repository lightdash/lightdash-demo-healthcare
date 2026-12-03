-- Medicare-enrolled clinicians, one row per ZIP code and primary specialty, with the specialty's group.
select
    zip5,
    state,
    primary_specialty,
    case
        when primary_specialty in ('FAMILY PRACTICE', 'INTERNAL MEDICINE', 'GENERAL PRACTICE', 'PEDIATRIC MEDICINE', 'GERIATRIC MEDICINE')
            then 'Primary care doctors'
        when primary_specialty in ('NURSE PRACTITIONER', 'PHYSICIAN ASSISTANT', 'CERTIFIED CLINICAL NURSE SPECIALIST (CNS)', 'CERTIFIED NURSE MIDWIFE (CNM)')
            then 'Nurse practitioners and physician assistants'
        when primary_specialty in ('PSYCHIATRY', 'CLINICAL PSYCHOLOGIST', 'CLINICAL SOCIAL WORKER', 'MENTAL HEALTH COUNSELOR',
                                   'MARRIAGE AND FAMILY THERAPIST', 'NEUROPSYCHIATRY', 'ADDICTION MEDICINE', 'PSYCHOLOGIST, CLINICAL')
            then 'Mental health professionals'
        when primary_specialty in ('EMERGENCY MEDICINE', 'HOSPITALIST', 'CRITICAL CARE (INTENSIVISTS)')
            then 'Hospital and emergency doctors'
        else 'Other specialists and therapists'
    end as specialty_group,
    clinicians
from {{ source('raw', 'cms_clinicians') }}
