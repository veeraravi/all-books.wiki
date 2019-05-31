
alter table db.tablename set tblproperties('EXTERNAL'='FALSE');
alter table db.tablename drop partition(as_of_date>=20180901,as_of_Date<=20181131);
alter table db.tablename set tblproperties('EXTERNAL'='TRUE');