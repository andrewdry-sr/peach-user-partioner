#! /bin/bash

S3_DEST_PATH_PREFIX="destunix/"

BUCKET=$(echo $1 | jq .Body | sed 's/\\//g' | sed 's/^.//;s/.$//' | jq -r .Records[].s3.bucket.name)
KEY=$(echo $1 | jq .Body | sed 's/\\//g' | sed 's/^.//;s/.$//' | jq -r .Records[].s3.object.key)
#FILENAME=$(echo $1 | jq .Body | sed 's/\\//g' | sed 's/^.//;s/.$//' | jq -r .Records[].s3.object.eTag)


echo $BUCKET
echo $KEY

SITE_KEY=$(echo $KEY | cut -d "/" -f 2)
TIMESTAMP=$(echo $KEY | cut -d "/" -f 3)
FILENAME=$(echo $KEY | cut -d "/" -f 4)

#echo  $1 | jq .Body | sed 's/\\//g' | sed 's/^.//;s/.$//' | jq -r .Records[]

aws s3 cp s3://$BUCKET/$KEY /tmp/$FILENAME

zcat /tmp/$FILENAME | jq -cr '.event.type as $k | "\($k)\t\(.)"' | awk -F\\t '{ file=$1".json"; print $2 >> "/tmp/dest/"file}'

gzip -r /tmp/dest

for f in /tmp/dest/*; do
    ff=${f%.json.gz}
    EVENT_TYPE=${ff#/tmp/dest/}
    DEST_KEY=$S3_DEST_PATH_PREFIX$SITE_KEY"/"$EVENT_TYPE"/"$TIMESTAMP"/"$EVENT_TYPE"_"$FILENAME
    aws s3 cp $f s3://$BUCKET/$DEST_KEY 
done

rm /tmp/dest/*



# zcat src/deard00000000045_raw0000805509.json.gz | head | grep -Po '"type":"[^"]*' | grep -o '[^"]*$'




