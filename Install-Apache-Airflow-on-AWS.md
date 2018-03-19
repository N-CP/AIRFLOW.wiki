### **1	Introduction**

This document describes the process that is to be followed for the Apache Airflow. Airflow is a platform to programmatically author, schedule and monitor workflows through dag. It shifts with the DAG scheduler, Web application (UI), Powerful CLI. Use Airflow to author as a directed acyclic graph (DAG) of task. The Airflow scheduler executes your task on an array of workers while following the specified dependency.

### **1.1	Purpose**
The Purpose of this document for Apache Airflow is to describe the various phases, activities performed by the Airflow.  It is used to schedule and monitor the workflows (programmatically).

### **1.2	Scope**

**In Scope**

•	Apache Airflow

•	Dags

•	Rabbitmq(Message Broker)

•	Mysql

•	Linux

   
### **2	Prerequisites**

1)	Linux Knowledge

2)	Linux OS/Mac OS/VMware Workstation/AWS

### **3	Installation and Working**

**3.1	 Login to root by using following command**

     $ sudo su

<kbd>![airflow1](https://github.com/N-CP/AIRFLOW/blob/master/image/airflow1.jpg)</kbd>

**3.2	 Install required libraries by running following commands**

     $ yum groupinstall “Development tools” 

     $ yum install zlib-devel bzip2-devel openssl-devel ncurses-devel sqlite-devel python-devel wget cyrus-sasl- 
       devel.x86_6

<kbd>![airflow2](https://github.com/N-CP/AIRFLOW/blob/master/image/airflow2.jpg)</kbd>

**3.3 Install python 2.7.6 by following commands**
	
     $ cd /opt

     $ sudo wget --no-check-certificate https://www.python.org/ftp/python/2.7.6/Python-2.7.6.tar.xz

<kbd>![airflow3](https://github.com/N-CP/AIRFLOW/blob/master/image/airflow3.png)</kbd>

     $ tar xf Python-2.7.6.tar.xz

     $ cd Python-2.7.6

     $ ./configure --prefix=/usr/local

<kbd>![airflow4](https://github.com/N-CP/AIRFLOW/blob/master/image/airflow4.jpg)</kbd>

     $ make && make altinstall

     $ ls -ltr /usr/local/bin/python*

<kbd>![airflow5](https://github.com/N-CP/AIRFLOW/blob/master/image/airflow5.jpg)</kbd>

     $ vi ~/.bashrc
          
     $ alias python='/usr/local/bin/python2.7'    #add this line in /.bashrc.

<kbd>![airflow6](https://github.com/N-CP/AIRFLOW/blob/master/image/airflow6.jpg)</kbd>


     $ source ~/.bashrc                (using this command  run  ~/.bashrc)

**3.4	Install PIP**

1)	Run Install

     $ cd /tmp/

     $ wget https://bootstrap.pypa.io/ez_setup.py

     $ python ez_setup.py

<kbd>![airflow7](https://github.com/N-CP/AIRFLOW/blob/master/image/airflow7.jpg)</kbd>


     $ unzip setuotools-33.1.1.zip

     $ cd setuptools-33.1.1

     $ easy_install pip

<kbd>![airflow8](https://github.com/N-CP/AIRFLOW/blob/master/image/airflow8.jpg)</kbd>

2)	Verify Installation

        $ which pip
 
#Should print out   “/bin/pip

**3.5	 Install Airflow**
	
Login as a root and run following commands

     $ pip install airflow==1.8.0

<kbd>![airflow9](https://github.com/N-CP/AIRFLOW/blob/master/image/airflow9.jpg)</kbd>

If it is giving following error 

<kbd>![airflow10](https://github.com/N-CP/AIRFLOW/blob/master/image/airflow10.jpg)</kbd>

Then run following command to install python packages

    $ yum install python-devel

It will give following result

<kbd>![airflow11](https://github.com/N-CP/AIRFLOW/blob/master/image/airflow11.jpg)</kbd>

Type “y”

<kbd>![airflow12](https://github.com/N-CP/AIRFLOW/blob/master/image/airflow12.jpg)</kbd>

It will download required packages for airflow and again run the following command

    $ pip install airflow ==1.8.0 

    $ pip install airflow[celery]==1.8.0

**3.6	 Install Rabbitmq (log in as root)**
 
    $ yum -y update

    $ yum install epel-release

<kbd>![airflow13](https://github.com/N-CP/AIRFLOW/blob/master/image/airflow13.jpg)</kbd>

    $ yum install rabbitmq-server

<kbd>![airflow14](https://github.com/N-CP/AIRFLOW/blob/master/image/airflow14.jpg)</kbd>

Start Rabbitmq-Server by using following command

    $rabbitmq-server start

<kbd>![airflow15](https://github.com/N-CP/AIRFLOW/blob/master/image/airflow15.jpg)</kbd>

Verify the rabbitmq status by following command

    $ rabbitmqctl status

<kbd>![airflow16](https://github.com/N-CP/AIRFLOW/blob/master/image/airflow16.jpg)</kbd>

Install Rabbitmq WebInterface by using command

     $ rabbitmq-plugins enable rabbitmq_management

Navigate rabbitmq 

http://{Host}:15672

Following is the web UI of Rabbitmq

<kbd>![airflow17](https://github.com/N-CP/AIRFLOW/blob/master/image/airflow17.jpg)</kbd>

After login you can see the following screen

<kbd>![airflow18](https://github.com/N-CP/AIRFLOW/blob/master/image/airflow18.jpg)</kbd>

For login into rabbitmq set the user and password into airflow.cfg as a broker url.


**3.7	 Install MySql dependancies.**

    $ yum install -y mysql-devel python-devel python-setuptools

<kbd>![airflow19](https://github.com/N-CP/AIRFLOW/blob/master/image/airflow19.jpg)</kbd>

    $ pip install MySQL-python

<kbd>![airflow20](https://github.com/N-CP/AIRFLOW/blob/master/image/airflow20.jpg)</kbd>

Install mysql-sever using following command

    $yum install mysql-server

<kbd>![airflow21](https://github.com/N-CP/AIRFLOW/blob/master/image/airflow21.jpg)</kbd>

Start mysql server using following command

    $ systemctl start mysqld

**3.8	 Configuring airflow**

    $ export AIRFLOW_HOME=~/airflow

    $ airflow initdb

Make the following changes in airflow configuration file (airflow/airflow.cfg)

•	Change the Executor to LocalExecutor (Recommended for production)

     >>executor = LocalExecutor

•	Set password authentication to “True”. Add following changes for Webserver

     >> authenticate = True

     >> auth_bakend = airflow.contrib.auth.backends.password_auth

•	Point SQL Alchemy to MySQL (if using MySQL)

    >>sql_alchemy_conn = mysql://{USERNAME}:{PASSWORD}@{MYSQL_HOST}:3306/airflow

•	Set dags are paused on startup. This is a good idea to avoid unwanted runs of the workflow. (Recommended)

    >> dags_are_paused_at_creation = True

•	Don’t load examples

    >> load_examples = False

•	Point Celery to MySQL (if using MySQL)

    >>celery_result_backend = db+mysql://{USERNAME}:{PASSWORD}@localhost:3306/airflow

•	Set the default_queue name used by CeleryExecutors (Optional: Primarily for if you have a preference of the 
        default queue name or plan on using the same broker for multiple airflow instances)

    >>default_queue = {YOUR_QUEUE_NAME_HERE}(any)

•	Setup MySQL (if using MySQL)

Login to the mysql machine

    $mysql –u root –p (press enter and enter the password set in airflow.cfg file)   

<kbd>![airflow22](https://github.com/N-CP/AIRFLOW/blob/master/image/airflow22.jpg)</kbd>

•	Create the airflow database if it doesn’t exist

    >> CREATE DATABASE airflow;

•	Grant access

    >> grant all on airflow.* TO ‘USERNAME'@'%' IDENTIFIED BY ‘{password}';

•	Select airflow as a database


<kbd>![airflow23](https://github.com/N-CP/AIRFLOW/blob/master/image/airflow23.jpg)</kbd>

•	Run initdb to setup the database tables

    $ airflow initdb

<kbd>![airflow24](https://github.com/N-CP/AIRFLOW/blob/master/image/airflow24.jpg)</kbd>

•	Show tables by using following command(login to mysql)

    Mysql> show tables;

<kbd>![airflow25](https://github.com/N-CP/AIRFLOW/blob/master/image/airflow25.jpg)</kbd>

•	Create needed directories

    $mkdir dags

    $mkdir logs

**3.9	 Controlling airflow services**

Starting Services

1)	Start Web Server 

    >>nohup airflow webserver $* >>  /logs/airflow/webserver.logs &

2)	Start Celery Workers

    >> nohup airflow worker $* >>  /logs/airflow/worker.logs &

3)	Star Scheduler

    >>nohup airflow scheduler >>  /logs/airflow/scheduler.logs &

•	Navigate to the Airflow UI

    >>http://{HOSTNAME}:8080/admin/

<kbd>![airflow26](https://github.com/N-CP/AIRFLOW/blob/master/image/airflow26.jpg)</kbd>


Login to mysql and fire following query under “users” table of “airflow” database For adding user and password for webUI
            
     >Insert into users values (1,'admin','abc@gmail.com','password') 

(For login details Set Login ID and Password in mysql “user” table)


•	After logged in you can see following screen where you can see your dags and you schedule those dags and perform operations.

<kbd>![airflow28](https://github.com/N-CP/AIRFLOW/blob/master/image/airflow28.jpg)</kbd>

DAG- In airflow, a DAG is collection of all the task you want to run, organized in a way that reflects their relationship and dependencies.

**(For any query of installation on centos and ubuntu follow the below link)**

http://site.clairvoyantsoft.com/installing-and-configuring-apache-airflow/ 
  












 





















 









