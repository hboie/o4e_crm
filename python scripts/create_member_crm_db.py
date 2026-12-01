#!/usr/bin/env python
# coding: utf-8

# # import #

# In[1]:


import re
import sys
from pathlib import Path
import pandas as pd
from openpyxl import load_workbook


# # shell call #

# In[2]:


member = 'boie'
base_dir = 'data'
data_dir = 'template'

if re.match('create_member_crm_db.py', sys.argv[0]):
    if len(sys.argv) >= 1:
        member = sys.argv[1]
    if len(sys.argv) >= 2:
        base_dir = sys.argv[2]
    if len(sys.argv) >= 3:
        data_dir = sys.argv[3]

folder = Path(base_dir) / data_dir
folder.mkdir(exist_ok=True)

filename = f"{folder}/{member}_crm_db.xlsx" 


# # load data #

# ## load master data ##

# In[3]:


customers_df = pd.read_pickle('./data/customers.pkl')
customers_df.head()


# In[4]:


plants_df = pd.read_pickle('./data/plants.pkl')
plants_df.head()


# In[5]:


productfamilies_df = pd.read_pickle('./data/productfamilies.pkl')
productfamilies_df.head()


# In[6]:


branches_df = pd.read_pickle('./data/branches.pkl')
branches_df.head()


# In[7]:


suppliers_df = pd.read_pickle('./data/suppliers.pkl')
suppliers_df.head()


# # create member crm_db #

# In[8]:


with pd.ExcelWriter(filename, engine="openpyxl") as writer:
    customers_df.to_excel(writer, sheet_name="MD_CUSTOMER", index=False)
    plants_df.to_excel(writer, sheet_name="MD_PLANTS", index=False)
    branches_df.to_excel(writer, sheet_name="MD_BRANCHES", index=False)
    suppliers_df.to_excel(writer, sheet_name="MD_SUPPLIERS", index=False)    
    productfamilies_df.to_excel(writer, sheet_name="MD_PRODUCTFAMILIES", index=False)


# In[9]:


wb = load_workbook(filename)

for ws in wb.worksheets: 
    for col in ws.columns:
        max_length = 0
        col_letter = col[0].column_letter

        for cell in col:
            if cell.value:
                max_length = max(max_length, len(str(cell.value)))

        ws.column_dimensions[col_letter].width = max_length + 4

wb.save(filename)

print(f"created file {filename}")

