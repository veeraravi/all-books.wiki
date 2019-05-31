
tables_list=$1
out_file=$2

echo "----------------------------------" > $2
echo "--" `date` "--" >> $2
echo "----------------------------------" >> $2

echo "" >> $2

for line in `cat ${tables_list}`;
do
  echo "------------------------------------" >> $2
  echo "---${line}---" >> $2
  echo "------------------------------------" >> $2

 beeline -u "jdbc:hive2://" --silent=true --outputformat=csv2 --showHeader=false -e "show create table $line" >> $2
  echo ";" >> $2
  echo "" >> $2
done
