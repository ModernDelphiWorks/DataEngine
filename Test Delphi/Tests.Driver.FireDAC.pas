unit Tests.Driver.FireDAC;

interface
uses
  DUnitX.TestFramework,

  System.SysUtils,
  Data.DB,

  FireDAC.Comp.Client,
  FireDAC.Stan.Def,
  FireDAC.Stan.Intf,
  FireDAC.Phys.SQLite,
  FireDAC.Phys.SQLiteDef,
  FireDAC.Stan.Option,
  FireDAC.Stan.Error,
  FireDAC.UI.Intf,
  FireDAC.Phys.Intf,
  FireDAC.Stan.Pool,
  FireDAC.Stan.Async,
  FireDAC.Phys,
  FireDAC.VCLUI.Wait,
  FireDAC.Stan.ExprFuncs,
  FireDAC.Comp.UI,
  FireDAC.DApt,
  FireDAC.Stan.Param,
  FireDAC.DatS,
  FireDAC.DApt.Intf,
  FireDAC.Comp.DataSet,

  DataEngine.FactoryInterfaces;

type
  [TestFixture]
  TTestDriverConnection = class(TObject)
  strict private
    FConnection: TFDConnection;
    FDBConnection: IDBConnection;
    FDBQuery: IDBQuery;
    FDBResultSet: IDBDataSet;
  public
    [Setup]
    procedure Setup;
    [TearDown]
    procedure TearDown;
    [Test]
    procedure TestConnect;
    [Test]
    procedure TestDisconnect;
    [Test]
    procedure TestExecuteDirect;
    [Test]
    procedure TestExecuteDirectParams;
    [Test]
    procedure TestQueryParamByNameExecuteDirect;
    [Test]
    procedure TestQueryParamByNameExecuteQuery;
    [Test]
    procedure TestExecuteScript;
    [Test]
    procedure TestAddScript;
    [Test]
    procedure TestExecuteScripts;
    [Test]
    procedure TestIsConnected;
    [Test]
    procedure TestInTransaction;
    [Test]
    procedure TestCreateQuery;
    [Test]
    procedure TestQueryParamsIsOwnedByTheQuery;
    [Test]
    procedure TestCreateDataSet;
    [Test]
    procedure TestStartTransaction;
    [Test]
    procedure TestCommit;
    [Test]
    procedure TestRollback;
  end;

implementation

uses
  DataEngine.FactoryFireDac,
  Tests.DataEngine.Consts;

{ TTestDriverConnection }

procedure TTestDriverConnection.Setup;
begin
  FConnection := TFDConnection.Create(nil);
  FConnection.Params.DriverID := 'SQLite';
  FConnection.Params.Database := '.\database.db3';
  FConnection.LoginPrompt := False;
  FConnection.TxOptions.Isolation := xiReadCommitted;
  FConnection.TxOptions.AutoCommit := False;

  FDBConnection := TFactoryFireDAC.Create(FConnection, dnSQLite);
end;

procedure TTestDriverConnection.TestCommit;
begin
  TestStartTransaction;

  FDBConnection.Commit;
  Assert.IsFalse(FDBConnection.InTransaction, 'FConnection.InTransaction = False');
end;

procedure TTestDriverConnection.TestExecuteDirect;
var
  LValue: String;
  LRandon: String;
begin
  LRandon := IntToStr( Random(9999) );

  FDBConnection.ExecuteDirect( Format(cSQLUPDATE, [QuotedStr(cDESCRIPTION + LRandon), '1']) );

  FDBQuery := FDBConnection.CreateQuery;
  FDBQuery.CommandText := Format(cSQLSELECT, ['1']);
  LValue := FDBQuery.ExecuteQuery.FieldByName('CLIENT_NAME').AsString;

  Assert.AreEqual(LValue, cDESCRIPTION + LRandon, LValue + ' <> ' + cDESCRIPTION + LRandon);
end;

procedure TTestDriverConnection.TestExecuteDirectParams;
var
  LParams: TParams;
  LRandon: String;
  LValue: String;
begin
  LRandon := IntToStr( Random(9999) );

  LParams := TParams.Create(nil);
  try
    with LParams.Add as TParam do
    begin
      Name := 'CLIENT_NAME';
      DataType := ftString;
      Value := cDESCRIPTION + LRandon;
      ParamType := ptInput;
    end;
    with LParams.Add as TParam do
    begin
      Name := 'CLIENT_ID';
      DataType := ftInteger;
      Value := 1;
      ParamType := ptInput;
    end;
    FDBConnection.ExecuteDirect(cSQLUPDATEPARAM, LParams);

    FDBResultSet := FDBConnection.CreateDataSet(Format(cSQLSELECT, ['1']));
    LValue := FDBResultSet.FieldByName('CLIENT_NAME').AsString;

    Assert.AreEqual(LValue, cDESCRIPTION + LRandon, LValue + ' <> ' + cDESCRIPTION + LRandon);
  finally
    LParams.Free;
  end;
end;

procedure TTestDriverConnection.TestQueryParamByNameExecuteDirect;
var
  LRandon: String;
  LValue: String;
begin
  LRandon := IntToStr(Random(9999));

  FDBQuery := FDBConnection.CreateQuery;
  FDBQuery.CommandText := cSQLUPDATEPARAM;
  FDBQuery.ParamByName('CLIENT_NAME').AsString := cDESCRIPTION + LRandon;
  FDBQuery.ParamByName('CLIENT_ID').AsInteger := 1;
  FDBQuery.ExecuteDirect;

  FDBResultSet := FDBConnection.CreateDataSet(Format(cSQLSELECT, ['1']));
  LValue := FDBResultSet.FieldByName('CLIENT_NAME').AsString;

  Assert.AreEqual(cDESCRIPTION + LRandon, LValue);
end;

procedure TTestDriverConnection.TestQueryParamByNameExecuteQuery;
var
  LValue: String;
  LQuery: IDBQuery;
  LDataSet: IDBDataSet;
begin
  LQuery := FDBConnection.CreateQuery;
  LQuery.CommandText := 'SELECT CLIENT_NAME FROM CLIENT WHERE CLIENT_ID = :CLIENT_ID';
  LQuery.ParamByName('CLIENT_ID').AsInteger := 1;
  LDataSet := LQuery.ExecuteQuery;
  LValue := LDataSet.FieldByName('CLIENT_NAME').AsString;

  Assert.IsFalse(LValue.IsEmpty, 'CLIENT_NAME should not be empty');
  Assert.AreEqual(1, LQuery.Params.Count, 'Persistent FParams should preserve parameter count');
  Assert.AreEqual('CLIENT_ID', LQuery.Params[0].Name);
end;

procedure TTestDriverConnection.TestExecuteScript;
begin
  Assert.Pass('');
end;

procedure TTestDriverConnection.TestExecuteScripts;
begin
  Assert.Pass('');
end;

procedure TTestDriverConnection.TestInTransaction;
begin
  FDBConnection.Connect;
  FDBConnection.StartTransaction;

  Assert.AreEqual(FDBConnection.InTransaction, FConnection.InTransaction, 'FConnection.InTransaction <> FFDConnection.InTransaction');

  FDBConnection.Rollback;
  FDBConnection.Disconnect;
end;

procedure TTestDriverConnection.TestIsConnected;
begin
  Assert.IsFalse(FDBConnection.IsConnected, 'FConnection.IsConnected = False');
end;

procedure TTestDriverConnection.TestRollback;
begin
  TestStartTransaction;

  FDBConnection.Rollback;
  Assert.IsFalse(FDBConnection.InTransaction, 'FConnection.InTransaction = False');
end;

procedure TTestDriverConnection.TestStartTransaction;
begin
  FDBConnection.StartTransaction;
  Assert.IsTrue(FDBConnection.InTransaction, 'FConnection.InTransaction = True');
end;

procedure TTestDriverConnection.TearDown;
begin
  if Assigned(FConnection) then
    FConnection.Free;
end;

procedure TTestDriverConnection.TestAddScript;
begin
  Assert.Pass('');
end;

procedure TTestDriverConnection.TestConnect;
begin
  FDBConnection.Connect;
  Assert.IsTrue(FDBConnection.IsConnected, 'FConnection.IsConnected = True');
end;

procedure TTestDriverConnection.TestCreateQuery;
var
  LValue: String;
  LRandon: String;
begin
  LRandon := IntToStr( Random(9999) );

  FDBQuery := FDBConnection.CreateQuery;
  FDBQuery.CommandText := Format(cSQLUPDATE, [QuotedStr(cDESCRIPTION + LRandon), '1']);
  FDBQuery.ExecuteDirect;

  FDBQuery.CommandText := Format(cSQLSELECT, ['1']);
  LValue := FDBQuery.ExecuteQuery.FieldByName('CLIENT_NAME').AsString;

  Assert.AreEqual(LValue, cDESCRIPTION + LRandon, LValue + ' <> ' + cDESCRIPTION + LRandon);
end;

procedure TTestDriverConnection.TestQueryParamsIsOwnedByTheQuery;
var
  LFirst: TParams;
  LSecond: TParams;
begin
  // Params used to return a NEW TParams on every read, and nobody freed it: the core reads it for
  // the monitor and the cache on every command, so each SQL leaked one TParams. The query now owns
  // one TParams and every read refreshes it.
  FDBQuery := FDBConnection.CreateQuery;
  FDBQuery.CommandText := cSQLUPDATEPARAM;

  LFirst := FDBQuery.Params;
  LSecond := FDBQuery.Params;
  Assert.AreSame(LFirst, LSecond, 'every read of Params returns the TParams owned by the query');
  Assert.AreEqual(2, LFirst.Count, 'with the parameters of the current command');

  FDBQuery.CommandText := Format(cSQLSELECT, ['1']);
  Assert.AreSame(LFirst, FDBQuery.Params, 'a new command keeps the same TParams');
  Assert.AreEqual(0, FDBQuery.Params.Count, 'and refreshes its content');
end;

procedure TTestDriverConnection.TestCreateDataSet;
begin
  FDBResultSet := FDBConnection.CreateDataSet(Format(cSQLSELECT, ['1']));

  Assert.IsTrue(FDBResultSet.RecordCount = 1, 'FDBResultSet.RecordCount = ' + IntToStr(FDBResultSet.RecordCount));
end;

procedure TTestDriverConnection.TestDisconnect;
begin
  FDBConnection.Disconnect;
  Assert.IsFalse(FDBConnection.IsConnected, 'FConnection.IsConnected = False');
end;

initialization
  TDUnitX.RegisterTestFixture(TTestDriverConnection);
end.




