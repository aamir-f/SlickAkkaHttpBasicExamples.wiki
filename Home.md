## DBIOActions and Transaction Management in Slick ##

### What is a transaction?Why we need transaction?
Transaction is a sequence of action to be executed as a unit for satisfying database integrity. For a transaction to be completed and database changes to made permanent, a transaction has to be completed in its entirety else it should not execute at all.If we have multiple related database actions while performing a single task then we need transactions.As a part of transaction, a single action should not execute as a unit...either all should execute or none.

### Slick Transactions
Slick gives option to handle transactions by executing database in a transactionally block.
`transactionally` block takes an instance of `DBIOAction`. To construct a transactionally block at least two actions are required.

### DBIOAction 
Anything which can be executed on a database is an instance of DBIOAction. 

_syntax_ : DBIOAction[R,S,E]

R-> Full materialized result type after execution of this Action.

S-> Streaming[T] for an element type T. For non-streaming DBIOActions it is NoStream.

E->The DBIOAction's effect type, e.g. Effect.Read with Effect.Write. When composing actions, the correct combined effect type    will be inferred. Effects can be used in user code, e.g. to automatically direct all read-only Actions to a slave database and write Actions to the master copy.

### DBIOAction Hierarchy

[[https://github.com/aamir-f/ScalaLearning/blob/dev/src/main/scala/images/DBIOAction-Hierarchy.PNG]]

.
### How to create DBIOActions
Calling `.result` on a any database query creates an instance of DBIOAction. 

Example 1:
```scala
  def createActionFromQuery(): FixedSqlStreamingAction[Seq[Employee], Employee, Read] ={
      employeeRepo.findAllQuery().result
  }
```  
  Here, _findAllQuery_ is slick lifted query. Calling _.result_ is creating `FixedSqlStreamingAction` of employee, the effect type is read here .
  
  Example 2:
```scala
  def createActionFromQuery(employee: Employee): FixedSqlAction[Employee, CustomPostgresDriver.api.NoStream, Write] ={
      employeeRepo.insertQuery(employee)
  }
```  

  Here, insertQuery from RelationalRepository is FixedSqlAction and effect type is write here.
  
### How to compose DBIOActions?

 Slick provides multiple ways of combining DBIO Actions to perform complex operations. Some of the major combinators are 
 
 - seq
 - andThen
 - asTry
 - failed
 - filter
 - flatMap
 - map
 - cleanUp
 - zip
 
 
 **seq**

 *Syntax* : DBIO.seq(action-1,action-2,....action-n) 
	takes a varargs list of actions to run in sequence, discarding their return value.
 
 _Example:_
 ```scala
  def createCompositeDBIO(department: Department,employees: List[Employee]): dbio.DBIOAction[Unit, NoStream, Write] = {
    val action1 = departmentRepo.insertQuery(department)
    val action2 = employeeRepo.insertBatchQuery(employees)
    val compositeAction = DBIO.seq(action1, action1)
    compositeAction
  }
  ```
 Here, the combined effect type is referred for the composed DBIOAction. we can execute this action by calling run method. 
  It will return the result wrapped inside Future.
 
 **andThen()**

	Syntax: (action1).andThen(action2)
 Run action2 after action1, if action1 completed successfully, and return the result of the action2. If either of the two actions fails, the resulting action also fails.

_Example:_
```scala
 def andThenExample(department: Department,employees: List[Employee]): dbio.DBIOAction[Option[Int], CustomPostgresDriver.api.NoStream, Write with Write] = {
    val action1 = departmentRepo.insertQuery(department)
    val action2 = employeeRepo.insertBatchQuery(employees)

    val compositeAction =  action1.andThen(action2)
    compositeAction
  }
 ``` 
**asTry**

Convert a successful result v of this action into a successful result Success(v) and a failure t into a successful result Failure(t). This is the most generic combinator that can be used for error recovery. 
If possible, use andFinally or cleanUp instead, because those combinators, unlike asTry, support streaming.

```scala
def asTryExample(department: Department,employees: List[Employee]): dbio.DBIOAction[Try[Department], NoStream, Write] = {
    val action = departmentRepo.insertQuery(department)
     action.asTry
  }
 ``` 
**failed**

Return an action which contains the Throwable with which this action failed as its result. 
If this action succeeded, the resulting action fails with a NoSuchElementException.

_Example :_
```scala
 def failedExample(department: Department): dbio.DBIOAction[Throwable, NoStream, Write] ={
    departmentRepo.insertQuery(department).failed
  }
 ``` 
**filter**

Filter the result of this action with the given predicate. If the predicate matches, the original result is returned, otherwise the resulting action fails with a `NoSuchElementException`.

_Example :_
```scala
  def filterActionExample(department: Department): Future[Department] ={
    val res=departmentRepo.insertQuery(department).filter(_.name.startsWith("zzzzzzz"))
    db.run(res)
  }
 ``` 
**flatMap**

Use the result produced by the successful execution of this action to compute and then run the next action in sequence. The resulting action fails if either this action, the computation, or the computed action fails.

_Example 1:_
```scala
  def flatMapWrongExample(department: Department, employee: Employee): dbio.DBIOAction[(Department, FixedSqlAction[Employee, CustomPostgresDriver.api.NoStream, Write]), NoStream, Write] = {
    for {
      action1 <- departmentRepo.insertQuery(department)
      action2 = employeeRepo.insertQuery(employee.copy(departmentId = Some(action1.id)))
    } yield (action1, action2)
  }
 ``` 
  **Here,this is returning a nested instance of DBIOAction(check the return type of the method), if we call `run` method on this , it will execute only the outer action.**


_Example2 :_
```scala
 def flatMapExample(department: Department, employee: Employee,userAccounts:List[UserAccount]): Future[(Department, Employee, Option[Int])] = {
    val query=for {
      action1 <- departmentRepo.insertQuery(department)
      action2 <- employeeRepo.insertQuery(employee.copy(departmentId = Some(action1.id)))
      action3 <- userAccountRepo.insertBatchQuery(userAccounts)
    } yield (action1, action2,action3)
    db.run(query)
  }
 ``` 
  Here, query is of type *dbio.DBIOAction[(Department, Employee, Option[Int]), NoStream, Write with Write with Write]* which can be executed to give materialized result.

  
**map**

  Transform the result of a successful execution of this action. If this action fails, the resulting action also fails.
 _Example :_
 ```scala
     def mapExample(department: Department, employee: Employee)= {
      val action1 = departmentRepo.insertQuery(department)
      val res=action1.map{department=>val action2=employeeRepo.insertQuery(employee.copy(departmentId = Some(department.id)))
      action2}
      db.run(res.map(x=>db.run(x)))
  }
  ```
**cleanUp**

 Run another action(cleanUpAction) after this action, whether it succeeds or fails, in order to clean up or
     transform an error produced by this action. 
	 The clean-up action is computed from the failure of this action, wrapped in `Some`, or `None` if this action succeeded.
 _keepFailure_
 If this action returns successfully, the resulting action also returns successfully unless the clean-up action fails. If this action fails and `keepFailure` is set to `true` (the default), the resulting action fails with the same error, no matter whether the clean-up action succeeds or fails. 
If `keepFailure` is set to `false`, an error from the clean-up action will override the error from this action. 

_Example:_
```scala
 object CleanUpRepo {
  val secondaryAction = sql"""select "Name" from base."Department" """.as[String]
  val tertiaryAction = sql"""select "IsRemoved" from base."Department" """.as[Boolean]

  def cleanUpMethod(t: Option[Throwable]): SqlStreamingAction[Vector[Any], Any, Effect] = {
    t match {
      case cmd: Some[PSQLException] => secondaryAction
      case _               => tertiaryAction
    }
  }
 }
 ```
  ```scala
 def cleanUpExample={
  val action = sql"""select "DepartmentId" from base."Department" """.as[Long]

  val res = action.cleanUp(t => {
    CleanUpRepo.cleanUpMethod(t).map(y=>println(y))
  })
  val result=DriverHelper.db.run(res)
  result.map(x=>println(x)).recover{
    case ex=> ex.printStackTrace()
    case _ =>println("here")
  }
 }
 ```
 
 **withPinnedSession**
 
If DBIOAction is composed of multiple database actions, they will all use the same session, even when sequenced with non-database actions. For non-composite or non-database actions, this has no effect.
 
 _Example :_
 ```scala
 def pinnedSessionExample(department: Department, employee: Employee) = {
    val action1 = departmentRepo.insertQuery(department)
    val action2=employeeRepo.insertQuery(employee)
    val action3=employeeRepo.deleteByIdQuery(1234678800000L,false)
   val res= DBIOAction.seq(action1,action2,action3).withPinnedSession
    db.run(res)
  }
 ``` 
**zip**

Run action2 after action1, if it completed successfully, and return the result of both actions. If either of the two actions fails, the resulting action also fails.
 
 _Example :_
 ```scala
    def zipExample(department: Department, employee: Employee): Future[(Department, Employee)] = {
    val action1 = departmentRepo.insertQuery(department)
    val action2=employeeRepo.insertQuery(employee)
   val res=action1.zip(action2)
    db.run(res)
  }
  ```
 **from**
 
Convert a Future to a DBIOAction.

_Example:_

```scala
  def fromExample() = {
    val dept = TableQuery[DepartmentTable]

    val currentTime = org.joda.time.DateTime.now
    val dept1 = Department(1, "FromTest", "FromTest", Some(1), None, false, false, 0, currentTime, 1, currentTime)
    val dept2 = Department(2, "FromTest", "FromTest", Some(1), None, false, false, 0, currentTime, 1, currentTime)
    val dept3 = Department(3, "FromTest", "FromTest", Some(1), None, false, false, 0, currentTime, 1, currentTime)
    val dept4 = Department(4, "FromTest", "FromTest", Some(1), None, false, false, 0, currentTime, 1, currentTime)
    // val insert= dept ++= List(dept1,dept2,dept3)
    val insert = (for {
      _ <- dept += dept1
      _ <- dept += dept2
      _ <- dept += dept3
    } yield ()).transactionally
    db.run(insert)
    val composedQuery = dept.filter(_.name.startsWith("FromTest"))
    val composedQueryFuture: Future[Seq[Department]] = db.run(composedQuery.result)
        val action = (for {
          insertActionsSequence <- DBIO.from(composedQueryFuture).map(x => x.map(y => dept += dept4))
          _ <- DBIO.sequence(insertActionsSequence)

          _ <- dept += dept4
        } yield ()).transactionally
        db.run(action)
  }
  ```
 **sequence**
 
Transform a TraversableOnce[ DBIO[R] ] into a DBIO[ TraversableOnce[R] ].

_Example:_
```scala
  def sequenceExample(): Future[Seq[Department]] = {
  for {
       depts <- departmentRepo.filterIncludeDeleted(_.isRemoved===true)
       action=DBIO.sequence(depts.map(dept=>departmentRepo.insertQuery(dept.copy(isRemoved=false,name = dept.name+"sequenceTestArchana"))))
       res<-db.run(action)
    }yield res
  }
 ``` 
**successful**

 Lift a constant value to a DBIOAction.
 
_ Example :_ 
 ```scala
   def successfulDBIOExample() = {
    val department = """select * from base."Department"""
    val action = DBIOAction.successful(department)
    db.run(action)
  }
 ``` 
###  Transactions with DBIOActions:

  we can call `transactionally` to execute any number of actions in a composite DBIOAction
   
 _Example:_

   ```scala
   def chapterQueries(chapters: Seq[Chapter]) = {
    for {
      existing <- chapterRepo.filter(_.id inSetBind chapters.map(_.id))
      newData = chapters.filterNot(x => existing.map(_.id).contains(x.id))
      deleted = chapters.filter(_.isRemoved == true)
      insert = chapterRepo.insertBatchQuery(newData.toList)
      updateFuture <- Future.sequence(chapters.filter(x => existing.map(_.id).contains(x.id) && !x.isRemoved).map(x => chapterRepo.updateByIdQuery(x.id, x)))
      update = DBIO.sequence(updateFuture.map(_._1))
      delete = DBIO.sequence(deleted.map(x => chapterRepo.deleteByIdQuery(x.id, false)))
     res = DBIOAction.seq(insert, update, delete)
	 finalRes<-db.run(res.transactionally)
    } yield finalRes
  }
  ```
 
Note : Any action which is capable of returning a collection can be converted to a _DatabasePublisher_ through *db.stream(action)*
