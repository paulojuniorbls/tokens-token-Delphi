program TokensTokenIntegraIADemo;

uses
  System.SysUtils,
  Vcl.Forms,
  uFrmMainDemo in 'uFrmMainDemo.pas' {FrmMainDemo},
  uFrmWebLocalhostDemo in 'uFrmWebLocalhostDemo.pas' {FrmWebLocalhostDemo},
  uDemoWebLocalhostHtml in 'uDemoWebLocalhostHtml.pas',
  uTokensTokenIntegraIA.LLM in '..\uTokensTokenIntegraIA.LLM.pas',
  uTokensTokenIntegraIA.Firebird in '..\uTokensTokenIntegraIA.Firebird.pas',
  uTokensTokenIntegraIA.HttpServer in '..\uTokensTokenIntegraIA.HttpServer.pas';

{$R *.res}

begin
  Application.Initialize;
  Application.MainFormOnTaskbar := True;
  Application.Title := ChangeFileExt(ExtractFileName(ParamStr(0)), '');
  Application.CreateForm(TFrmMainDemo, FrmMainDemo);
  Application.Run;
end.
