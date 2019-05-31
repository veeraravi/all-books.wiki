##----PERFORMING PARAMETER CHECKS----##
if [ $# -ne 1 ]; then
   echo "Invalid number of parameters passed. Hence, exiting the process..."
   echo "Usage: o_gen_hive_cleanup.sh dev"
   exit 1
else
   echo "The required number of parameters are passed! Proceeding with the execution..."
   export ENV=`echo $1 | tr [A-Z] [a-z]`
fi


##----PERFORMING VARIABLES AND CONFIG PRESETS----##
export TABLE_LIST=/tmp/${ENV}_hive_stage_tables.dat
export JUNK_TABLE_LIST=/tmp/${ENV}_hive_stage_junk-tables.dat
export HQLFILE=/tmp/${ENV}_hive_junk_cleanup.hql


case $ENV in
dev)
export SCHEMA=d_stg
;;

test)
export SCHEMA=t_stg
;;

cert)
export SCHEMA=p_stg
;;

prod)
export SCHEMA=p_stg
;;

*)
echo "INVALID ENVIRONMENT PARAMETER PASSED! HENCE EXITING..."
exit 1
;;
esac


rm -f $TABLE_LIST $JUNK_TABLE_LIST $HQLFILE 2>&-


hive -e "show tables in ${SCHEMA};" | grep -v ^\# | grep -v ^WARN: >> $TABLE_LIST
cat $TABLE_LIST | grep -v "_stg$" >> $JUNK_TABLE_LIST
for TABLE in `cat ${JUNK_TABLE_LIST} | grep -v "_stg$"`
do
	echo -e "alter table ${SCHEMA}.${TABLE} set tblproperties('EXTERNAL'='FALSE');" >> $HQLFILE
	echo -e "drop table ${SCHEMA}.${TABLE}; \n\n" >> $HQLFILE
done

