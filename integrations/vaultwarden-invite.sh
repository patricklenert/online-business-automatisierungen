#!/bin/bash

# Verwende Windmill Ressourcen anstelle von .env
BW_PASSWORD="${1:-vaultwarden.example.com}"
ORGANIZATION_ID="${2:-00000000-0000-0000-0000-000000000000}"
VAULTWARDEN_URL="${3:-https://vaultwarden.example.com}"  # Neue Variable für Server-URL

# Konfiguriere Server-URL
bw config server $VAULTWARDEN_URL

# Unlock Bitwarden CLI und hole Session Key
session_key="$(bw unlock --raw --passwordenv $BW_PASSWORD)"


# Hole alle Nutzer aus Vaultwarden
all_users="$(bw list --session $session_key users | jq -r '.[].email')"

# Hole existierende Organisationsmitglieder um Duplikate zu vermeiden
existing_members="$(bw list --session $session_key org-members --organizationid $ORGANIZATION_ID | jq -r '.[].email')"

# Lade jeden Nutzer ein, der noch nicht Mitglied ist
for user_email in $all_users; do
    is_member=false
    for existing in $existing_members; do
        if [[ "$user_email" == "$existing" ]]; then
            is_member=true
            break
        fi
    done
    
    if [[ "$is_member" == "false" ]]; then
        echo "Lade Nutzer $user_email ein..."
        bw org-member invite --session $session_key --organizationid $ORGANIZATION_ID "$user_email"
    fi
done

# Kurze Pause um sicherzustellen, dass die Einladungen verarbeitet wurden
sleep 2

# Bestätige alle ausstehenden Einladungen
echo "Bestätige alle ausstehenden Einladungen..."
org_members="$(bw list --session $session_key org-members --organizationid $ORGANIZATION_ID | jq -c '.[] | select( .status == 1 )' | jq -c '.id' | tr -d '"')"
for member_id in ${org_members[@]}; do
    bw confirm --session $session_key org-member $member_id --organizationid $ORGANIZATION_ID
done

echo "Fertig! Alle Nutzer wurden eingeladen und bestätigt."