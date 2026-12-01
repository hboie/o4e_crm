#!/bin/bash

template="data/ONE CRM reporting template.xlsx"
project="sefi efrapo polarbearings"

create_project_partner_crm_db=create_project_partner_crm_db.py
create_member_crm_db=create_member_crm_db.py

script_dir=/home/agent/scripts
python=/home/agent/o4e/bin/python
data_dir=/data/sftp
base_dir=upload
template_dir=template

cd $script_dir

for partner in $(ls $data_dir); do
    cur_date=`date +"%Y-%m-%d %H:%M:%S"`

    partner_base=$data_dir/$partner/$base_dir

    target_dir=$partner_base/$template_dir
    
    echo "copy data to $target_dir"

    if [ ! -d $target_dir ]; then
	echo "create directory $target_dir"
	mkdir $target_dir
    fi

    cp "$template" $target_dir

    case " $project " in
    *" $partner "*)
        echo "$partner - create project partner crm-db"
	$python $create_project_partner_crm_db $partner $partner_base $template_dir
        ;;
    *)
        echo "$partner - create member crm-db"
	$python $create_member_crm_db $partner $partner_base $template_dir
        ;;
    esac
done

