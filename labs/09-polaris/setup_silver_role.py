import os,json,urllib.request
from pathlib import Path
base='http://polaris:8181/api/management/v1'
cat=os.environ['KUBERNETES_NAMESPACE']
def call(method,path,payload):
    request=urllib.request.Request(base+path,data=json.dumps(payload).encode(),headers={'Authorization':'Bearer '+os.environ['TOKEN'],'Polaris-Realm':'POLARIS','Content-Type':'application/json'},method=method)
    return json.loads(urllib.request.urlopen(request).read() or '{}')
response=call('POST','/principals',{'principal':{'name':'silver_only','properties':{}},'credentialRotationRequired':False})
credentials=response['credentials']
p=Path('/home/onyxia/.polaris-silver.env')
p.write_text('POLARIS_SILVER_CREDENTIAL='+credentials['clientId']+':'+credentials['clientSecret']+chr(10))
p.chmod(0o600)
call('POST','/principal-roles',{'principalRole':{'name':'silver_only_role','properties':{}}})
call('POST',f'/catalogs/{cat}/catalog-roles',{'catalogRole':{'name':'silver_reader','properties':{}}})
for privilege in ['NAMESPACE_LIST','TABLE_LIST','NAMESPACE_READ_PROPERTIES','TABLE_READ_PROPERTIES','TABLE_READ_DATA']:
    call('PUT',f'/catalogs/{cat}/catalog-roles/silver_reader/grants',{'grant':{'type':'namespace','namespace':['silver'],'privilege':privilege}})
call('PUT','/principals/silver_only/principal-roles',{'principalRole':{'name':'silver_only_role'}})
call('PUT',f'/principal-roles/silver_only_role/catalog-roles/{cat}',{'catalogRole':{'name':'silver_reader'}})
print('SILVER_ROLE_CREATED')
