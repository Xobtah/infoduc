use futures::{Stream, StreamExt as _};

pub trait Extractor {
    type Output;
    type Error;

    fn to_stream(&mut self) -> impl Stream<Item = Result<Self::Output, Self::Error>> + Unpin;
}

pub trait Transformer {
    type Input;
    type Output;
    type Error;

    fn transform(&self, input: Self::Input) -> Result<Self::Output, Self::Error>;
}

pub trait Loader {
    type Input;
    type Error;

    fn load(&mut self, input: Self::Input) -> Result<(), Self::Error>;
}

pub async fn pipeline<
    PipelineError,
    E: Extractor,
    T: Transformer<Input = E::Output>,
    L: Loader<Input = T::Output>,
>(
    extractor: &mut E,
    transformer: &T,
    loader: &mut L,
) -> Result<(), PipelineError>
where
    PipelineError: From<E::Error>,
    PipelineError: From<T::Error>,
    PipelineError: From<L::Error>,
{
    log::debug!("infoduc::pipeline start");
    let mut input_stream = extractor.to_stream();
    while let Some(data) = input_stream.next().await {
        log::debug!("infoduc::pipeline receiving data");
        let data = data?;
        log::debug!("infoduc::pipeline processing data");
        let data = transformer.transform(data)?;
        log::debug!("infoduc::pipeline loading data");
        loader.load(data)?;
        log::debug!("infoduc::pipeline data has been processed");
    }
    log::debug!("infoduc::pipeline end");
    Ok(())
}

pub struct Identity<T>(std::marker::PhantomData<T>);

impl<T> Transformer for Identity<T> {
    type Input = T;
    type Output = T;
    type Error = ();

    fn transform(&self, input: Self::Input) -> Result<Self::Output, Self::Error> {
        Ok(input)
    }
}
