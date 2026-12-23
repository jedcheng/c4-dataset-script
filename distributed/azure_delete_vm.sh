#!/usr/bin/env bash
# Fully delete an Azure VM with everything it was created with: OS + data disks,
# NIC, public IP, NSG and (if nothing else uses it) its virtual network.
# Deleting a VM in the portal leaves the public IP (billed) and often the disks behind.
#
#   ./azure_delete_vm.sh <resource-group> <vm-name>          # dry run: list what would go
#   ./azure_delete_vm.sh <resource-group> <vm-name> --yes    # delete
#
# Run `CC_STATE=... python3 record_usage.py --out ...` first: Azure Monitor
# metrics disappear with the VM.
set -euo pipefail
RG=${1:?resource group}; VM=${2:?vm name}; GO=${3:-}

q() { az vm show -g "$RG" -n "$VM" --query "$1" -o tsv; }
NICS=$(q "networkProfile.networkInterfaces[].id")
DISKS="$(q storageProfile.osDisk.managedDisk.id) $(q 'storageProfile.dataDisks[].managedDisk.id')"
IPS=""; NSGS=""; VNETS=""
for nic in $NICS; do
  IPS+=" $(az network nic show --ids "$nic" --query 'ipConfigurations[].publicIPAddress.id' -o tsv)"
  NSGS+=" $(az network nic show --ids "$nic" --query 'networkSecurityGroup.id' -o tsv)"
  for sn in $(az network nic show --ids "$nic" --query 'ipConfigurations[].subnet.id' -o tsv); do
    VNETS+=" ${sn%/subnets/*}"
  done
done
VNETS=$(tr ' ' '\n' <<<"$VNETS" | sort -u | xargs)

echo "VM:      $VM"
for x in $DISKS; do echo "disk:    ${x##*/}"; done
for x in $NICS; do echo "nic:     ${x##*/}"; done
for x in $IPS; do echo "ip:      ${x##*/}"; done
for x in $NSGS; do echo "nsg:     ${x##*/}"; done
for x in $VNETS; do echo "vnet:    ${x##*/} (only if no other NIC uses it)"; done
[ "$GO" = "--yes" ] || { echo "dry run; add --yes to delete"; exit 0; }

az vm delete -g "$RG" -n "$VM" --yes
for x in $NICS; do az network nic delete --ids "$x"; done
for x in $IPS; do az network public-ip delete --ids "$x"; done
[ -n "${DISKS// /}" ] && az disk delete --ids $DISKS --yes
for x in $NSGS; do az network nsg delete --ids "$x" || echo "kept nsg ${x##*/} (still in use)"; done
for x in $VNETS; do
  used=$(az network vnet show --ids "$x" --query 'length(subnets[].ipConfigurations[])' -o tsv)
  if [ "${used:-0}" = 0 ]; then az network vnet delete --ids "$x"; else echo "kept vnet ${x##*/} ($used NICs left)"; fi
done
echo "left in $RG:"; az resource list -g "$RG" --query "[?contains(name, '$VM')].name" -o tsv
