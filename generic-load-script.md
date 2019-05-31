##----PERFORMING PARAMETER CHECKS----##
if [ $# -ne 2 ]; then
   echo "Invalid number of parameters passed. Hence, exiting the process..."
   echo "Usage: "
   exit 1
else
   echo "The required number of parameters are passed! Proceeding with the execution..."
   export TABLE_NAME=`echo $1 | tr [A-Z] [a-z]`
   export ENV=`echo $2 | tr [A-Z] [a-z]`
fi


##----PERFORMING VARIABLES AND CONFIG PRESETS----##
export LOG_DT=`date +%Y%m%d%H%M%S`
export LOG_FILE=/tmp/${TABLE_NAME}_HIST_${LOG_DT}.log
export SCRIPT_NAME=$0
export SCRIPT_PATH=`dirname $SCRIPT_NAME`

case $ENV in
dev)
export ENV_CONF=${SCRIPT_PATH}/history_loads_env_${ENV}.conf
export LOAD_CONF=${SCRIPT_PATH}/history_loads_params_${ENV}.conf
;;

test)
export ENV_CONF=${SCRIPT_PATH}/history_loads_env_${ENV}.conf
export LOAD_CONF=${SCRIPT_PATH}/history_loads_params_${ENV}.conf
;;

cert)
export ENV_CONF=${SCRIPT_PATH}/history_loads_env_${ENV}.conf
export LOAD_CONF=${SCRIPT_PATH}/history_loads_params_${ENV}.conf
;;

prod)
export ENV_CONF=${SCRIPT_PATH}/history_loads_env_${ENV}.conf
export LOAD_CONF=${SCRIPT_PATH}/history_loads_params_${ENV}.conf
;;

*)
echo "INVALID ENVIRONMENT PARAMETER PASSED! HENCE EXITING..."
exit 1
;;
esac


##----CHECK WHETHER BOTH THE ENVIRONMENT AND LOAD PARAM CONFIG FILES ARE PRESENT.  IF BOTH ARE PRESENT, THEN PROCEED FURTHER. OTHERWISE, EXIT RUNNING THE CODE----##
if ( [ -f $ENV_CONF ] && [ -f $LOAD_CONF ] ); then
	echo -e "Both environment config and load config files exists. Hence, proceeding further...\n\n" >> $LOG_FILE
	source $ENV_CONF
	source $LOAD_CONF "${TABLE_NAME}"
else
	echo -e "One or more config files missing.  Hence can't proceed further!!!\n\n" >> $LOG_FILE
	exit 3
fi


##----CALLING THE KEYTAB RENEWAL SCRIPT BEFORE STARTING THE JOB EXECUTION----##
sh -vx ${KEYTAB_FILE}



##----EMAIL NOTIFICATION FUNCTION THAT NOTIFIES THE USERS ON ACCOUNT OF JOB SUCCESS AND FAILURE----##
f_email_notification() {
        $EMAIL_SCRIPT $1 $2 $3 $4
}


##----PERFORMING SQOOP IMPORT FROM TERADATA AND LOAD THE SAME INTO HIVE FOR THE GIVEN TABLE WITH GIVEN DATE RANGES. LOOPS THROUGH FOR EACH DATE-SET IN THE GIVEN DATE-RANGES----##
export DATE_LIST=`echo $DATE_RANGE | sed 's/|/ /g'`
for DATE_SET in $DATE_LIST
do
        export START_DATE=`echo $DATE_SET | awk -F "," '{print $1}'`
        export END_DATE=`echo $DATE_SET | awk -F "," '{print $2}'`
        export SQOOP_START_TIME=`date '+20%y/%m/%d %r'`
	export COL_LIST=`hive -e "describe ${STG_DB}.${TABLE_NAME}" 2>&- | grep -v ^# | grep -v ^WARN: | sed 's/ //g' | head -n -3 | awk -F " " '{print $1}' | tr '\n' ',' | sed 's/,$//'`

       # if [ ! -f /tmp/${TABLE_NAME}_unload_${START_DATE}_${END_DATE}.success ]; then
     		echo "The Teradata extraction process has started for the table $TD_HIST_TBL at $SQOOP_START_TIME for the given date range of $START_DATE and $END_DATE" >> $LOG_FILE
        	sqoop import --connect "jdbc:teradata://${TD_SERVER}/database=${TD_DB}" --username "${TD_USERNAME}" --password-file "${PASSWD_FILE}"  --table "${TD_HIST_TBL}" --columns "$COL_LIST" --split-by "${SPLIT_KEY}" --where "$SPLIT_KEY >= $START_DATE and $SPLIT_KEY <= $END_DATE"  --append -m $NO_OF_MAPPERS  --target-dir "${TARGET_DIR}" --fields-terminated-by "${FIELD_DELIMITER}" >> $LOG_FILE
	        #echo "My Start Date: $START_DATE  and My End Date: $END_DATE" >> $LOG_FILE
        	export SQOOP_RC=$?
	        export SQOOP_END_TIME=`date '+20%y/%m/%d %r'`

        	if [ $SQOOP_RC -eq 0 ]; then
	           echo -e "The Teradata extraction process has completed SUCCESSFULLY for the table $TD_HIST_TBL at $SQOOP_END_TIME for the given date range of $START_DATE and $END_DATE\n\n" >> $LOG_FILE
		   #touch /tmp/${TABLE_NAME}_unload_${START_DATE}_${END_DATE}.success
        	   f_email_notification "$TD_HIST_TBL" "Y" "$START_DATE" "$END_DATE"
	        else
        	   echo -e "The Teradata extraction process has FAILED for the table $TD_HIST_TBL at $SQOOP_END_TIME for the given date range of $START_DATE and $END_DATE\n\n" >> $LOG_FILE
	           f_email_notification "$TD_HIST_TBL" "N" "$START_DATE" "$END_DATE"
		   exit $SQOOP_RC
	        fi

	#else
##----GENERATING THE TEMP AND TARGET HIVE TABLE DDLs ON THE FLY----##
		export HIVE_START_TIME=`date '+20%y/%m/%d %r'`
		echo -e "HIVE LOAD PROCESS FOR THE TABLE $TABLE_NAME HAS STARTED AT $HIVE_START_TIME FOR THE GIVEN DATE RANGE OF $START_DATE AND $END_DATE\n\n" >> $LOG_FILE
		export HIVE_TEMP_TABLE_SCHEMA=`hive -e "describe ${STG_DB}.${TABLE_NAME}" 2>&- | grep -v ^# | grep -v ^WARN: | sed 's/ //g' | head -n -3 | tr '\n' ',' | sed 's/timestamp/date/g'| sed 's/etl_load_ts	date/etl_load_ts	timestamp/1' | sed 's/,$//'`
		export HIVE_TGT_TABLE_SCHEMA=`hive -e "describe ${STG_DB}.${TABLE_NAME}" 2>&- | grep -v ^# | grep -v ^WARN: | sed 's/ //g' | head -n -3 | awk -F " " '{print $1}' | tr '\n' ',' | sed 's/,$//'`


##----CALLING BEELINE TO CREATE TEMP TABLE(IF NOT EXISTS) ON TOP OF THE DATA UNLOADED FROM TERADATA.  THEN, LOADING THE SAME INTO TARGET STG TABLE IN HIVE----##	
		beeline -u "jdbc:hive2://${HADOOP_EDGE_NODE}:10000/default;ssl=${HIVE_JDBC_URL_SSL};principal=${HIVE_JDBC_URL_PRINCIPAL}" -e "CREATE EXTERNAL TABLE IF NOT EXISTS ${TEMP_DB}.${HIVE_TEMP_TABLE}(${HIVE_TEMP_TABLE_SCHEMA}) ROW FORMAT DELIMITED FIELDS TERMINATED BY '$FIELD_DELIMITER' LINES TERMINATED BY '\n' location '${TARGET_DIR}';
set hive.exec.dynamic.partition.mode=nonstrict;
set hive.exec.dynamic.partition=true;
set hive.exec.max.dynamic.partitions.pernode=3000;
set hive.exec.max.dynamic.partitions=5000;
set hive.exec.max.created.files=900000;
set mapreduce.reduce.memory.mb=6144;
set mapred.reduce.tasks=365;
set mapreduce.map.memory.mb=9000;
set mapreduce.map.java.opts=-Xmx7200m;
set mapreduce.reduce.memory.mb=9000;
set mapreduce.reduce.java.opts=-Xmx7200m;

alter table ${TEMP_DB}.${HIVE_TEMP_TABLE} set tblproperties ('serialization.null.format'='null');

insert into  table ${STG_DB}.${TABLE_NAME}  partition (${SPLIT_KEY}) SELECT ${HIVE_TGT_TABLE_SCHEMA} from  ${TEMP_DB}.${HIVE_TEMP_TABLE} where ${SPLIT_KEY} >= $START_DATE and $SPLIT_KEY <= $END_DATE;
"
		HIVE_LD_RC=$?
		export HIVE_END_TIME=`date '+20%y/%m/%d %r'`
		if [ $HIVE_LD_RC -eq 0 ]; then
        		echo -e "HIVE LOAD SCRIPT FOR THE TABLE $TABLE_NAME HAS BEEN COMPLETED SUCCESSFULLY AT $HIVE_END_TIME FOR THE DATE RANGE $START_DATE AND $END_DATE\n\n" >> $LOG_FILE
			#mv $LOAD_CONF /tmp/
			#rm /tmp/${TABLE_NAME}_unload_${START_DATE}_${END_DATE}.success
			f_email_notification "$TABLE_NAME" "Y" "$START_DATE" "$END_DATE"
			#exit 0
		else
        		echo -e "HIVE LOAD SCRIPT FOR THE TABLE $TABE_NAME HAS FAILED! AT $HIVE_END_TIME FOR THE DATE RANGE $START_DATE AND $END_DATE\n\n" >> $LOG_FILE
			f_email_notification "$TABLE_NAME" "N" "$START_DATE" "$END_DATE"
	        	exit $HIVE_LD_RC
		fi

	#fi
done

##----PERFORMING PARAMETER CHECKS----##
if [ $# -ne 2 ]; then
   echo "Invalid number of parameters passed. Hence, exiting the process..."
   echo "Usage: "
   exit 1
else
   echo "The required number of parameters are passed! Proceeding with the execution..."
   export TABLE_NAME=`echo $1 | tr [A-Z] [a-z]`
   export ENV=`echo $2 | tr [A-Z] [a-z]`
fi


##----PERFORMING VARIABLES AND CONFIG PRESETS----##
export LOG_DT=`date +%Y%m%d%H%M%S`
export LOG_FILE=/tmp/${TABLE_NAME}_HIST_${LOG_DT}.log
export SCRIPT_NAME=$0
export SCRIPT_PATH=`dirname $SCRIPT_NAME`

case $ENV in
dev)
export ENV_CONF=${SCRIPT_PATH}/history_loads_env_${ENV}.conf
export LOAD_CONF=${SCRIPT_PATH}/history_loads_params_${ENV}.conf
;;

test)
export ENV_CONF=${SCRIPT_PATH}/history_loads_env_${ENV}.conf
export LOAD_CONF=${SCRIPT_PATH}/history_loads_params_${ENV}.conf
;;

cert)
export ENV_CONF=${SCRIPT_PATH}/history_loads_env_${ENV}.conf
export LOAD_CONF=${SCRIPT_PATH}/history_loads_params_${ENV}.conf
;;

prod)
export ENV_CONF=${SCRIPT_PATH}/history_loads_env_${ENV}.conf
export LOAD_CONF=${SCRIPT_PATH}/history_loads_params_${ENV}.conf
;;

*)
echo "INVALID ENVIRONMENT PARAMETER PASSED! HENCE EXITING..."
exit 1
;;
esac


##----CHECK WHETHER BOTH THE ENVIRONMENT AND LOAD PARAM CONFIG FILES ARE PRESENT.  IF BOTH ARE PRESENT, THEN PROCEED FURTHER. OTHERWISE, EXIT RUNNING THE CODE----##
if ( [ -f $ENV_CONF ] && [ -f $LOAD_CONF ] ); then
	echo -e "Both environment config and load config files exists. Hence, proceeding further...\n\n" >> $LOG_FILE
	source $ENV_CONF
	source $LOAD_CONF "${TABLE_NAME}"
else
	echo -e "One or more config files missing.  Hence can't proceed further!!!\n\n" >> $LOG_FILE
	exit 3
fi


##----CALLING THE KEYTAB RENEWAL SCRIPT BEFORE STARTING THE JOB EXECUTION----##
sh -vx ${KEYTAB_FILE}



##----EMAIL NOTIFICATION FUNCTION THAT NOTIFIES THE USERS ON ACCOUNT OF JOB SUCCESS AND FAILURE----##
f_email_notification() {
        $EMAIL_SCRIPT $1 $2 $3 $4
}


##----PERFORMING SQOOP IMPORT FROM TERADATA AND LOAD THE SAME INTO HIVE FOR THE GIVEN TABLE WITH GIVEN DATE RANGES. LOOPS THROUGH FOR EACH DATE-SET IN THE GIVEN DATE-RANGES----##
export DATE_LIST=`echo $DATE_RANGE | sed 's/|/ /g'`
for DATE_SET in $DATE_LIST
do
        export START_DATE=`echo $DATE_SET | awk -F "," '{print $1}'`
        export END_DATE=`echo $DATE_SET | awk -F "," '{print $2}'`
        export SQOOP_START_TIME=`date '+20%y/%m/%d %r'`
	export COL_LIST=`hive -e "describe ${STG_DB}.${TABLE_NAME}" 2>&- | grep -v ^# | grep -v ^WARN: | sed 's/ //g' | head -n -3 | awk -F " " '{print $1}' | tr '\n' ',' | sed 's/,$//'`

       # if [ ! -f /tmp/${TABLE_NAME}_unload_${START_DATE}_${END_DATE}.success ]; then
     		echo "The Teradata extraction process has started for the table $TD_HIST_TBL at $SQOOP_START_TIME for the given date range of $START_DATE and $END_DATE" >> $LOG_FILE
        	sqoop import --connect "jdbc:teradata://${TD_SERVER}/database=${TD_DB}" --username "${TD_USERNAME}" --password-file "${PASSWD_FILE}"  --table "${TD_HIST_TBL}" --columns "$COL_LIST" --split-by "${SPLIT_KEY}" --where "$SPLIT_KEY >= $START_DATE and $SPLIT_KEY <= $END_DATE"  --append -m $NO_OF_MAPPERS  --target-dir "${TARGET_DIR}" --fields-terminated-by "${FIELD_DELIMITER}" >> $LOG_FILE
	        #echo "My Start Date: $START_DATE  and My End Date: $END_DATE" >> $LOG_FILE
        	export SQOOP_RC=$?
	        export SQOOP_END_TIME=`date '+20%y/%m/%d %r'`

        	if [ $SQOOP_RC -eq 0 ]; then
	           echo -e "The Teradata extraction process has completed SUCCESSFULLY for the table $TD_HIST_TBL at $SQOOP_END_TIME for the given date range of $START_DATE and $END_DATE\n\n" >> $LOG_FILE
		   #touch /tmp/${TABLE_NAME}_unload_${START_DATE}_${END_DATE}.success
        	   f_email_notification "$TD_HIST_TBL" "Y" "$START_DATE" "$END_DATE"
	        else
        	   echo -e "The Teradata extraction process has FAILED for the table $TD_HIST_TBL at $SQOOP_END_TIME for the given date range of $START_DATE and $END_DATE\n\n" >> $LOG_FILE
	           f_email_notification "$TD_HIST_TBL" "N" "$START_DATE" "$END_DATE"
		   exit $SQOOP_RC
	        fi

	#else
##----GENERATING THE TEMP AND TARGET HIVE TABLE DDLs ON THE FLY----##
		export HIVE_START_TIME=`date '+20%y/%m/%d %r'`
		echo -e "HIVE LOAD PROCESS FOR THE TABLE $TABLE_NAME HAS STARTED AT $HIVE_START_TIME FOR THE GIVEN DATE RANGE OF $START_DATE AND $END_DATE\n\n" >> $LOG_FILE
		export HIVE_TEMP_TABLE_SCHEMA=`hive -e "describe ${STG_DB}.${TABLE_NAME}" 2>&- | grep -v ^# | grep -v ^WARN: | sed 's/ //g' | head -n -3 | tr '\n' ',' | sed 's/timestamp/date/g'| sed 's/etl_load_ts	date/etl_load_ts	timestamp/1' | sed 's/,$//'`
		export HIVE_TGT_TABLE_SCHEMA=`hive -e "describe ${STG_DB}.${TABLE_NAME}" 2>&- | grep -v ^# | grep -v ^WARN: | sed 's/ //g' | head -n -3 | awk -F " " '{print $1}' | tr '\n' ',' | sed 's/,$//'`


##----CALLING BEELINE TO CREATE TEMP TABLE(IF NOT EXISTS) ON TOP OF THE DATA UNLOADED FROM TERADATA.  THEN, LOADING THE SAME INTO TARGET STG TABLE IN HIVE----##	
		beeline -u "jdbc:hive2://${HADOOP_EDGE_NODE}:10000/default;ssl=${HIVE_JDBC_URL_SSL};principal=${HIVE_JDBC_URL_PRINCIPAL}" -e "CREATE EXTERNAL TABLE IF NOT EXISTS ${TEMP_DB}.${HIVE_TEMP_TABLE}(${HIVE_TEMP_TABLE_SCHEMA}) ROW FORMAT DELIMITED FIELDS TERMINATED BY '$FIELD_DELIMITER' LINES TERMINATED BY '\n' location '${TARGET_DIR}';
set hive.exec.dynamic.partition.mode=nonstrict;
set hive.exec.dynamic.partition=true;
set hive.exec.max.dynamic.partitions.pernode=3000;
set hive.exec.max.dynamic.partitions=5000;
set hive.exec.max.created.files=900000;
set mapreduce.reduce.memory.mb=6144;
set mapred.reduce.tasks=365;
set mapreduce.map.memory.mb=9000;
set mapreduce.map.java.opts=-Xmx7200m;
set mapreduce.reduce.memory.mb=9000;
set mapreduce.reduce.java.opts=-Xmx7200m;

alter table ${TEMP_DB}.${HIVE_TEMP_TABLE} set tblproperties ('serialization.null.format'='null');

insert into  table ${STG_DB}.${TABLE_NAME}  partition (${SPLIT_KEY}) SELECT ${HIVE_TGT_TABLE_SCHEMA} from  ${TEMP_DB}.${HIVE_TEMP_TABLE} where ${SPLIT_KEY} >= $START_DATE and $SPLIT_KEY <= $END_DATE;
"
		HIVE_LD_RC=$?
		export HIVE_END_TIME=`date '+20%y/%m/%d %r'`
		if [ $HIVE_LD_RC -eq 0 ]; then
        		echo -e "HIVE LOAD SCRIPT FOR THE TABLE $TABLE_NAME HAS BEEN COMPLETED SUCCESSFULLY AT $HIVE_END_TIME FOR THE DATE RANGE $START_DATE AND $END_DATE\n\n" >> $LOG_FILE
			#mv $LOAD_CONF /tmp/
			#rm /tmp/${TABLE_NAME}_unload_${START_DATE}_${END_DATE}.success
			f_email_notification "$TABLE_NAME" "Y" "$START_DATE" "$END_DATE"
			#exit 0
		else
        		echo -e "HIVE LOAD SCRIPT FOR THE TABLE $TABE_NAME HAS FAILED! AT $HIVE_END_TIME FOR THE DATE RANGE $START_DATE AND $END_DATE\n\n" >> $LOG_FILE
			f_email_notification "$TABLE_NAME" "N" "$START_DATE" "$END_DATE"
	        	exit $HIVE_LD_RC
		fi

	#fi
done

